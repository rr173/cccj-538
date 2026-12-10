"""
End-to-end disk-budget and resumability workload for pagination tasks.

This is the 6144-instrument scenario from the pagination specification:

* 6144 documents contain duplicate calibration sequence numbers;
* every coefficient is 4096 random bytes stored as Base64 text;
* 96 publishes each replace one instrument's sequence and equal-length
  coefficient;
* six full-table pagination tasks are opened at six distinct versions;
* two of those tasks are paged interleaved while publishing continues;
* compaction runs during the workload and again before reopening;
* the original ordinary JSON import file is moved outside the measured
  database directory;
* after compaction and reopening without the source JSON, all six task
  credentials must still page through their exact pinned views;
* every file in the database directory (including temporary files) must fit
  the reserved 44 MiB.

Run with:  python3 -I -B benchmark_pagination.py
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import sys
import tempfile

sys.path.insert(0, '/workspace')

from tinydb import PublishDB  # noqa: E402
from tinydb.publisher import PageTaskClosedError, PageCredentialError  # noqa: E402

BUDGET = 44 * 1024 * 1024
DOCUMENT_COUNT = 6144
COEFFICIENT_BYTES = 4096
PUBLISH_COUNT = 96
OPEN_VERSIONS = (0, 16, 32, 48, 64, 80)
PAGE_SIZE = 256
TABLE = 'instruments'
FIELD = 'calibration_seq'
LOW = 1
HIGH = 10_000_000
INTERLEAVED_TASK_INDEXES = (0, 2)


def random_base64_coefficient() -> str:
    return base64.b64encode(os.urandom(COEFFICIENT_BYTES)).decode('ascii')


def directory_bytes(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            full = os.path.join(root, name)
            try:
                total += os.path.getsize(full)
            except FileNotFoundError:
                # A concurrent cleanup/rename can remove a temp file.
                pass
    return total


def temporary_files(path: str) -> list[str]:
    result = []
    for root, _dirs, files in os.walk(path):
        for name in files:
            if name.endswith('.tmp') or '.compact.tmp' in name:
                result.append(os.path.join(root, name))
    return result


def build_seed() -> tuple[dict[str, dict[int, dict]], list[str]]:
    coefficients = [random_base64_coefficient() for _ in range(DOCUMENT_COUNT)]
    documents: dict[int, dict] = {}
    for doc_id, coefficient in enumerate(coefficients, start=1):
        # 6144 / 1024 = 6 documents share every initial sequence number.
        sequence = (doc_id % 1024) + 1
        documents[doc_id] = {
            'doc_id': doc_id,
            FIELD: sequence,
            'coefficient': coefficient,
        }
    return {TABLE: documents}, coefficients


def expected_view(
    seed_documents: dict[int, dict],
    updated_coefficients: dict[int, str],
    version: int,
) -> list[tuple[int, int, dict]]:
    state: dict[int, dict] = {
        doc_id: dict(document) for doc_id, document in seed_documents.items()
    }
    for publish_version in range(1, version + 1):
        doc_id = publish_version  # publish k updates instrument k
        state[doc_id] = {
            'doc_id': doc_id,
            FIELD: 10_000 + publish_version,
            'coefficient': updated_coefficients[publish_version],
        }

    rows: list[tuple[int, int, dict]] = []
    for doc_id, document in state.items():
        value = document.get(FIELD)
        if isinstance(value, bool) or not isinstance(value, int):
            continue
        if LOW <= value <= HIGH:
            rows.append((value, doc_id, document))
    rows.sort(key=lambda row: (row[0], row[1]))
    return rows


def page_all(pdb: PublishDB, credential: str) -> list:
    documents = []
    current = credential
    pages = 0
    while current is not None:
        page = pdb.read_page(current)
        # Re-reading the exact same credential must be idempotent.
        assert pdb.read_page(current) == page
        documents.extend(page.documents)
        pages += 1
        current = page.next_credential
    return documents


def main() -> int:
    root = tempfile.mkdtemp(prefix='pagebench_root_')
    import_dir = os.path.join(root, 'import')
    db_dir = os.path.join(root, 'db')
    os.makedirs(import_dir, exist_ok=True)
    os.makedirs(db_dir, exist_ok=True)
    base_json = os.path.join(import_dir, 'initial.json')
    journal = os.path.join(db_dir, 'pub.log')

    seed_tables, seed_coefficients = build_seed()
    seed_documents = seed_tables[TABLE]
    with open(base_json, 'w', encoding='utf-8') as handle:
        json.dump(
            {
                TABLE: {
                    str(doc_id): document
                    for doc_id, document in seed_documents.items()
                }
            },
            handle,
            separators=(',', ':'),
            ensure_ascii=False,
        )
    initial_json_size = os.path.getsize(base_json)
    print(f'initial ordinary JSON: {initial_json_size / 2**20:.2f} MiB')

    pdb = PublishDB(journal, source_json=base_json)
    sanity = pdb.snapshot()
    assert len(sanity.table(TABLE)) == DOCUMENT_COUNT
    sanity.close()

    # The ordinary import file is removed from the database/measurement area.
    moved_dir = tempfile.mkdtemp(prefix='pagebench_import_moved_')
    moved_json = os.path.join(moved_dir, 'initial.json')
    shutil.move(base_json, moved_json)
    assert not os.path.exists(base_json)

    updated_coefficients: dict[int, str] = {
        version: random_base64_coefficient()
        for version in range(1, PUBLISH_COUNT + 1)
    }

    tasks = {}
    task_order: list = []
    max_dir_bytes = directory_bytes(db_dir)

    def open_task(version: int) -> None:
        task = pdb.open_page_task(
            TABLE, FIELD, LOW, HIGH, PAGE_SIZE
        )
        assert task.version == version
        assert task.total_documents == DOCUMENT_COUNT
        tasks[version] = task
        task_order.append(task)
        print(
            f'opened task v{version:02d}: {task.task_id} '
            f'pages={task.total_pages}'
        )

    # Version zero is the first pinned view.
    open_task(0)
    interleaved_cursors: dict[int, str | None] = {
        INTERLEAVED_TASK_INDEXES[0]: task_order[INTERLEAVED_TASK_INDEXES[0]].credential
    }
    interleaved_step = 0

    for version in range(1, PUBLISH_COUNT + 1):
        doc_id = version
        pdb.publish('workstation-A', version, [(
            TABLE,
            doc_id,
            {
                'doc_id': doc_id,
                FIELD: 10_000 + version,
                'coefficient': updated_coefficients[version],
            },
        )])

        if version in OPEN_VERSIONS:
            open_task(version)

        # Interleave page reads for two tasks once both exist.  Credentials
        # are reusable page tokens, so this does not consume the tasks.
        if version >= OPEN_VERSIONS[INTERLEAVED_TASK_INDEXES[1]] and version % 2 == 0:
            task_index = INTERLEAVED_TASK_INDEXES[interleaved_step % 2]
            task = task_order[task_index]
            credential = interleaved_cursors.setdefault(
                task_index, task.credential
            )
            if credential is not None:
                page = pdb.read_page(credential)
                assert pdb.read_page(credential) == page
                interleaved_cursors[task_index] = page.next_credential
            interleaved_step += 1

        # One compaction in the middle of the publishing/task lifecycle.
        if version == PUBLISH_COUNT // 2:
            pdb.compact()
            max_dir_bytes = max(max_dir_bytes, directory_bytes(db_dir))

    pdb.compact()
    max_dir_bytes = max(max_dir_bytes, directory_bytes(db_dir))
    compacted_size = directory_bytes(db_dir)
    temps = temporary_files(db_dir)
    print(f'compacted database directory: {compacted_size / 2**20:.2f} MiB')
    print(f'max database directory seen:   {max_dir_bytes / 2**20:.2f} MiB')
    print(f'residual temp files:          {len(temps)}')
    assert not temps, temps

    # Close the first process and reopen with NO source JSON.
    pdb.close()
    pdb = PublishDB(journal)
    reopened_size = directory_bytes(db_dir)
    print(f'reopened database directory:  {reopened_size / 2**20:.2f} MiB')
    print(
        f'budget:                       {BUDGET / 2**20:.2f} MiB '
        f'(headroom {(BUDGET - reopened_size) / 2**20:.2f} MiB)'
    )
    assert reopened_size <= BUDGET, (
        f'database+continuation files are {reopened_size} bytes, '
        f'budget is {BUDGET}'
    )

    for task in task_order:
        documents = page_all(pdb, task.credential)
        expected = expected_view(
            seed_documents, updated_coefficients, task.version
        )
        assert len(documents) == DOCUMENT_COUNT, (
            task.version, len(documents)
        )
        actual_keys = [
            (document.doc_id, document.document[FIELD])
            for document in documents
        ]
        expected_keys = [(doc_id, sequence) for sequence, doc_id, _ in expected]
        assert actual_keys == expected_keys, (
            f'order mismatch for task pinned at v{task.version}'
        )
        for actual, (_sequence, doc_id, expected_doc) in zip(
            documents, expected, strict=True
        ):
            assert actual.doc_id == doc_id
            assert actual.document == expected_doc, (
                f'document mismatch v{task.version} doc {doc_id}'
            )
        print(
            f'task v{task.version:02d}: all {len(documents)} documents '
            'match its pinned committed view'
        )

    # A credential from another library must not work.
    other_journal = os.path.join(root, 'other.db', 'other.log')
    other = PublishDB(other_journal)
    try:
        other.read_page(task_order[0].credential)
    except PageCredentialError:
        pass
    else:
        raise AssertionError('credential was accepted by another library')
    other.close()

    # Closing all tasks makes their credentials fail explicitly; a later
    # compaction removes their durable task state/history.
    for task in task_order:
        pdb.close_page_task(task.credential)
        try:
            pdb.read_page(task.credential)
        except PageTaskClosedError:
            pass
        else:
            raise AssertionError('closed task credential remained readable')

    pdb.compact()
    pdb.close()
    pdb = PublishDB(journal)
    for task in task_order:
        try:
            pdb.read_page(task.credential)
        except PageCredentialError:
            pass
        else:
            raise AssertionError('task survived close+compaction as readable')
    pdb.close()

    final_size = directory_bytes(db_dir)
    assert final_size <= BUDGET
    assert not temporary_files(db_dir)
    print(f'final after close/compact:    {final_size / 2**20:.2f} MiB')
    print('RESULT: PASS')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
