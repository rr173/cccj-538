"""
Tests for durable, version-pinned resumable pagination (PublishDB).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys

import pytest

from tinydb import (
    PublishDB,
    Page,
    PageTask,
    PageCredentialError,
    PageTaskClosedError,
    InvalidPageTask,
)


TABLE = 'instruments'
FIELD = 'check_no'


def seed(path: str, documents: dict[int, dict] | None = None) -> None:
    if documents is None:
        documents = {
            1: {FIELD: 10, 'name': 'one'},
            2: {FIELD: 10, 'name': 'two'},
            3: {FIELD: 5, 'name': 'three'},
            10: {FIELD: 5, 'name': 'ten'},
            4: {FIELD: True, 'name': 'bool-is-not-int'},
            5: {FIELD: 11.0, 'name': 'float-is-not-int'},
            6: {FIELD: '7', 'name': 'string-is-not-int'},
            7: {'other': 1, 'name': 'missing-field'},
        }
    with open(path, 'w', encoding='utf-8') as handle:
        json.dump({TABLE: {str(doc_id): doc for doc_id, doc in documents.items()}},
                  handle)


@pytest.fixture()
def paths(tmp_path):
    base = tmp_path / 'base.json'
    journal = tmp_path / 'journal' / 'pub.log'
    seed(str(base))
    return str(base), str(journal)


def open_db(paths, **kwargs):
    base, journal = paths
    return PublishDB(journal, source_json=base, **kwargs)


def all_pages(pdb: PublishDB, credential: str) -> list:
    docs = []
    current = credential
    while current is not None:
        page = pdb.read_page(current)
        assert pdb.read_page(current) == page
        docs.extend(page.documents)
        current = page.next_credential
    return docs


def test_open_validates_specification(paths):
    pdb = open_db(paths)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task('', FIELD, 1, 100, 10)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, '', 1, 100, 10)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, FIELD, True, 100, 10)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, FIELD, 1, 100.0, 10)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, FIELD, 10, 1, 10)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, FIELD, 1, 100, 0)
    with pytest.raises(InvalidPageTask):
        pdb.open_page_task(TABLE, FIELD, 1, 100, True)
    pdb.close()


def test_selection_order_tie_and_boolean_exclusion(paths):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 10, page_size=2)
    assert isinstance(task, PageTask)
    assert task.version == 0
    assert task.total_documents == 4
    assert task.total_pages == 2
    assert task.low == 1 and task.high == 10 and task.page_size == 2

    first = pdb.read_page(task.credential)
    assert isinstance(first, Page)
    # value 5 ties doc IDs 3 and 10: numeric order puts 3 before 10.
    assert [(d.doc_id, d.document[FIELD]) for d in first.documents] == [
        (3, 5), (10, 5)
    ]
    assert first.next_credential is not None

    second = pdb.read_page(first.next_credential)
    # value 10 ties doc IDs 1 and 2.
    assert [(d.doc_id, d.document[FIELD]) for d in second.documents] == [
        (1, 10), (2, 10)
    ]
    assert second.next_credential is None
    assert all_pages(pdb, task.credential) == [
        pdb.read_page(task.credential).documents[0],
        pdb.read_page(task.credential).documents[1],
        second.documents[0],
        second.documents[1],
    ]
    pdb.close()


def test_retry_same_page_returns_identical_result_and_next_token(paths):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    page = pdb.read_page(task.credential)
    assert pdb.read_page(task.credential) == page
    next_credential = page.next_credential
    assert pdb.read_page(next_credential).next_credential == (
        pdb.read_page(next_credential).next_credential
    )
    pdb.close()


def test_empty_selection_still_has_empty_first_page(paths):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1000, 2000, page_size=10)
    assert task.total_documents == 0
    assert task.total_pages == 1
    page = pdb.read_page(task.credential)
    assert page.documents == ()
    assert page.next_credential is None
    pdb.close()


def test_task_pins_version_against_later_changes_and_compaction(paths):
    pdb = open_db(paths)
    old_task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    assert old_task.version == 0

    # Change the first sorted document's sequence far outside the old range
    # and replace its complete document.
    pdb.publish('ws', 1, [(TABLE, 3, {
        'name': 'three-moved', FIELD: 999, 'coefficient': 'x' * 100,
    })])
    pdb.publish('ws', 2, [(TABLE, 1, {
        'name': 'one-moved', FIELD: 30, 'coefficient': 'y' * 100,
    })])

    new_task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=10)
    assert new_task.version == 2
    old_docs = all_pages(pdb, old_task.credential)
    assert [(d.doc_id, d.document) for d in old_docs] == [
        (3, {FIELD: 5, 'name': 'three'}),
        (10, {FIELD: 5, 'name': 'ten'}),
        (1, {FIELD: 10, 'name': 'one'}),
        (2, {FIELD: 10, 'name': 'two'}),
    ]
    new_docs = all_pages(pdb, new_task.credential)
    assert [(d.doc_id, d.document[FIELD]) for d in new_docs] == [
        (10, 5), (2, 10), (1, 30)
    ]

    pdb.compact()
    assert [d.document['name'] for d in all_pages(
        pdb, old_task.credential
    )] == ['three', 'ten', 'one', 'two']
    assert [d.document['name'] for d in all_pages(
        pdb, new_task.credential
    )] == ['ten', 'two', 'one-moved']
    pdb.close()

    # Reopen without supplying the source JSON: the compacted journal is
    # self-contained and the pinned tasks survive.
    reopened = PublishDB(paths[1])
    old_after = all_pages(reopened, old_task.credential)
    new_after = all_pages(reopened, new_task.credential)
    assert [(d.doc_id, d.document) for d in old_after] == [
        (3, {FIELD: 5, 'name': 'three'}),
        (10, {FIELD: 5, 'name': 'ten'}),
        (1, {FIELD: 10, 'name': 'one'}),
        (2, {FIELD: 10, 'name': 'two'}),
    ]
    assert [(d.doc_id, d.document) for d in new_after] == [
        (10, {FIELD: 5, 'name': 'ten'}),
        (2, {FIELD: 10, 'name': 'two'}),
        (1, {
            FIELD: 30,
            'name': 'one-moved',
            'coefficient': 'y' * 100,
        }),
    ]
    reopened.close()


def test_credential_is_bound_to_library_and_task(paths, tmp_path):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    pdb.close()

    other_journal = str(tmp_path / 'other' / 'j.log')
    other = PublishDB(other_journal)
    with pytest.raises(PageCredentialError):
        other.read_page(task.credential)
    with pytest.raises(PageCredentialError):
        other.close_page_task(task.credential)
    other.close()

    reopened = PublishDB(paths[1])
    with pytest.raises(PageCredentialError):
        reopened.read_page('not-a-credential')
    with pytest.raises(PageCredentialError):
        reopened.read_page(task.credential.replace('TDPG1', 'TDPG2'))
    # Tamper with the signature.
    tampered = task.credential[:-1] + (
        '0' if task.credential[-1] != '0' else '1'
    )
    with pytest.raises(PageCredentialError):
        reopened.read_page(tampered)
    reopened.close()


def test_close_task_is_durable_and_credentials_fail(paths):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    page = pdb.read_page(task.credential)
    next_credential = page.next_credential
    pdb.close_page_task(task.credential)
    with pytest.raises(PageTaskClosedError):
        pdb.read_page(task.credential)
    with pytest.raises(PageTaskClosedError):
        pdb.read_page(next_credential)
    # Closing again is idempotent.
    pdb.close_page_task(task.credential)
    pdb.close()

    reopened = PublishDB(paths[1])
    with pytest.raises((PageTaskClosedError, PageCredentialError)):
        reopened.read_page(task.credential)
    with pytest.raises((PageTaskClosedError, PageCredentialError)):
        reopened.read_page(next_credential)

    # Compaction may remove the closed task entirely; the credential still
    # fails with a clear pagination error.
    reopened.compact()
    reopened.close()
    again = PublishDB(paths[1])
    with pytest.raises(PageCredentialError):
        again.read_page(task.credential)
    again.close()


def test_torn_page_open_tail_is_discarded(paths):
    base, journal = paths
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    pdb.close()
    good_size = os.path.getsize(journal)

    # Append a structurally plausible but incomplete page-open frame.
    with open(journal, 'ab') as handle:
        handle.write(b'TDPG-TORN-PAGE-OPEN')
        handle.flush()
        os.fsync(handle.fileno())
    torn_size = os.path.getsize(journal)

    for cut in range(1, min(30, torn_size - good_size + 1)):
        with open(journal, 'r+b') as handle:
            handle.truncate(torn_size - cut)
        reopened = PublishDB(journal, source_json=base)
        # The confirmed task from before the torn append remains readable.
        assert len(all_pages(reopened, task.credential)) == 4
        reopened.close()
        # Restore the full torn append for the next cut by recreating it.
        with open(journal, 'ab') as handle:
            handle.write(b'TDPG-TORN-PAGE-OPEN')

    # A clean reopen repairs/discards the tail and still works.
    reopened = PublishDB(journal, source_json=base)
    assert len(all_pages(reopened, task.credential)) == 4
    reopened.close()


def test_torn_close_frame_is_either_dropped_or_kept_whole(paths):
    base, journal = paths
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    pdb.close()

    good_size = os.path.getsize(journal)

    def append_close_frame() -> int:
        with open(journal, 'ab') as handle:
            PublishDB._write_frame(
                None,  # type: ignore[arg-type]
                handle.fileno(),
                5,  # _REC_PAGE_CLOSE
                {'id': task.task_id},
            )
            handle.flush()
            os.fsync(handle.fileno())
        return os.path.getsize(journal)

    full_size = append_close_frame()
    frame_len = full_size - good_size
    assert frame_len > 0

    for cut in range(1, frame_len + 1):
        with open(journal, 'r+b') as handle:
            handle.truncate(full_size - cut)
        reopened = PublishDB(journal, source_json=base)
        # A torn close is discarded as a partial tail; the confirmed open
        # task remains usable.
        assert len(all_pages(reopened, task.credential)) == 4
        reopened.close()
        append_close_frame()

    # The fully written close is confirmed and survives reopening.
    reopened = PublishDB(journal, source_json=base)
    with pytest.raises(PageTaskClosedError):
        reopened.read_page(task.credential)
    reopened.close()


def test_killed_process_task_survives_without_close(paths, tmp_path):
    worker = f"""
import sys, os, signal
sys.path.insert(0, {('/workspace')!r})
from tinydb import PublishDB
base = {paths[0]!r}
journal = {paths[1]!r}
pdb = PublishDB(journal, source_json=base)
task = pdb.open_page_task({TABLE!r}, {FIELD!r}, 1, 100, 2)
print(task.credential)
sys.stdout.flush()
os.kill(os.getpid(), signal.SIGKILL)
"""
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
    result = subprocess.run(
        [sys.executable, '-I', '-B', '-c', worker],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    assert result.returncode == -signal.SIGKILL, result.stderr
    credential = result.stdout.strip().splitlines()[-1]

    reopened = PublishDB(paths[1])
    docs = all_pages(reopened, credential)
    assert [(d.doc_id, d.document[FIELD]) for d in docs] == [
        (3, 5), (10, 5), (1, 10), (2, 10)
    ]
    reopened.close()


def test_interrupted_compaction_keeps_tasks_and_views(paths):
    pdb = open_db(paths)
    task = pdb.open_page_task(TABLE, FIELD, 1, 100, page_size=2)
    pdb.publish('ws', 1, [(TABLE, 3, {FIELD: 9, 'name': 'changed'})])
    pdb.close()

    journal = paths[1]
    stale_tmp = f'{journal}.999999.compact.tmp'
    with open(stale_tmp, 'wb') as handle:
        handle.write(b'TDBJNL1\npartial checkpoint')
    reopened = PublishDB(journal, source_json=paths[0])
    assert not os.path.exists(stale_tmp)
    docs = all_pages(reopened, task.credential)
    assert [(d.doc_id, d.document) for d in docs] == [
        (3, {FIELD: 5, 'name': 'three'}),
        (10, {FIELD: 5, 'name': 'ten'}),
        (1, {FIELD: 10, 'name': 'one'}),
        (2, {FIELD: 10, 'name': 'two'}),
    ]
    reopened.compact()
    assert all_pages(reopened, task.credential) is not None
    reopened.close()
