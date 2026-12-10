"""
Tests for the shared multi-station service (tinydb.service).

Covers station-namespaced publishing/lookup/batch reads, the JSON HTTP API
and error mapping, the retry-capable client, and the West-side admin
migration endpoint that pulls an East source and registers the migrated site.
"""

from __future__ import annotations

import json
import os
import threading
import time

import pytest

from tinydb import (
    PublishDB,
    PublishConflict,
    STATUS_ACKED,
    STATUS_COMMITTED,
)
from tinydb.migration import MigrationSessionRegistry
from tinydb.service import (
    ServiceError,
    StationClient,
    PublishHub,
    UnknownSite,
    create_server,
)


# ---------------------------------------------------------------------------
# Hub level
# ---------------------------------------------------------------------------


def make_station(path: str, tag: str) -> PublishDB:
    base = path + '.base.json'
    with open(base, 'w', encoding='utf-8') as handle:
        json.dump({
            'instruments': {
                '17': {'name': f'{tag}-doc17'},
            },
        }, handle)
    pdb = PublishDB(path, source_json=base)
    pdb.publish('bench-1', 42, [
        ('instruments', 17, {'name': f'{tag}-42'}),
    ])
    return pdb


def test_hub_keeps_identical_keys_per_station_isolated(tmp_path):
    east = make_station(str(tmp_path / 'east.log'), 'east')
    west = make_station(str(tmp_path / 'west.log'), 'west')
    hub = PublishHub({'east': east, 'west': west})

    assert hub.site_ids() == ('east', 'west')
    assert hub.versions() == {'east': 1, 'west': 1}

    # Same workstation + seq + table + doc id, different records.
    assert hub.lookup('east', 'bench-1', 42).version == 1
    assert hub.lookup('west', 'bench-1', 42).version == 1
    east_doc = hub.read_documents('east', [('instruments', 17)])[0]['document']
    west_doc = hub.read_documents('west', [('instruments', 17)])[0]['document']
    assert east_doc == {'name': 'east-42'}
    assert west_doc == {'name': 'west-42'}

    # Publishing through the hub stays inside the named station.
    result = hub.publish('east', 'bench-1', 43, [
        ('instruments', 17, {'name': 'east-43'}),
    ])
    assert result.version == 2
    assert hub.read_documents('east', [('instruments', 17)])[0]['document'] == {
        'name': 'east-43',
    }
    assert hub.read_documents('west', [('instruments', 17)])[0]['document'] == {
        'name': 'west-42',
    }
    hub.close_all()


def test_hub_unknown_site_and_batch_read_semantics(tmp_path):
    pdb = make_station(str(tmp_path / 'e.log'), 'e')
    hub = PublishHub({'east': pdb})
    with pytest.raises(UnknownSite):
        hub.get('nope')
    with pytest.raises(UnknownSite):
        hub.publish('nope', 'w', 1, [('instruments', 17, {})])

    group = hub.read_documents('east', [
        ('instruments', 17),
        ('instruments', 18),
        ('missing_table', 1),
    ])
    assert [item['doc_id'] for item in group] == [17, 18, 1]
    assert group[0]['found'] is True
    assert group[1]['found'] is False and group[1]['document'] is None
    assert group[2]['found'] is False

    with pytest.raises(Exception):
        hub.read_documents('east', [('instruments',)])  # malformed target
    with pytest.raises(Exception):
        hub.read_documents('east', [])
    hub.close_all()


def test_hub_ack_is_per_station(tmp_path):
    east = make_station(str(tmp_path / 'e.log'), 'e')
    west = make_station(str(tmp_path / 'w.log'), 'w')
    hub = PublishHub({'east': east, 'west': west})
    hub.acknowledge('east', 'bench-1', 42)
    assert hub.lookup('east', 'bench-1', 42).status == STATUS_ACKED
    assert hub.lookup('west', 'bench-1', 42).status == STATUS_COMMITTED
    hub.close_all()


# ---------------------------------------------------------------------------
# HTTP server + client
# ---------------------------------------------------------------------------


@pytest.fixture()
def server(tmp_path):
    east = make_station(str(tmp_path / 'east.log'), 'east')
    west = make_station(str(tmp_path / 'west.log'), 'west')
    east.acknowledge('bench-1', 42)  # East's 42 is already signed.
    hub = PublishHub({'east': east, 'west': west})
    srv = create_server('127.0.0.1', 0, hub,
                        source_registry=MigrationSessionRegistry())
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    client = StationClient(
        f'http://127.0.0.1:{srv.server_address[1]}', timeout=10
    )
    assert client.wait_ready(10)
    yield srv, client, hub
    srv.shutdown()
    srv.server_close()
    hub.close_all()


def test_http_publish_lookup_read_ack_roundtrip(server):
    _srv, client, _hub = server
    sites = {item['site']: item['version'] for item in client.sites()}
    assert sites == {'east': 1, 'west': 1}

    # East 42 was acknowledged before the test.
    receipt = client.lookup('east', 'bench-1', 42)
    assert receipt.status == STATUS_ACKED and receipt.version is None
    # West 42 is still committed with its own version 1.
    assert client.lookup('west', 'bench-1', 42) == (STATUS_COMMITTED, 1)

    result = client.publish('east', 'bench-1', 100, [
        ('instruments', 17, {'name': 'http-east-100', 'nested': [1, 2]}),
    ])
    assert result.status == STATUS_COMMITTED and result.version == 2

    again = client.publish('east', 'bench-1', 100, [
        ('instruments', 17, {'name': 'http-east-100', 'nested': [1, 2]}),
    ])
    assert again.version == 2  # identical retry -> original version

    with pytest.raises(ServiceError) as exc:
        client.publish('east', 'bench-1', 100, [
            ('instruments', 17, {'name': 'DIFFERENT'}),
        ])
    assert exc.value.status == 409 and exc.value.code == 'publish_conflict'
    assert exc.value.payload['version'] == 2

    docs = client.read('east', [('instruments', 17), ('instruments', 777)])
    assert docs[0]['document'] == {
        'name': 'http-east-100', 'nested': [1, 2],
    }
    assert docs[1]['found'] is False

    table_docs = client.read_table('west', 'instruments', [17])
    assert table_docs[0]['document'] == {'name': 'west-42'}

    ack = client.acknowledge('west', 'bench-1', 42)
    assert ack.watermark == 42
    assert client.lookup('west', 'bench-1', 42).status == STATUS_ACKED


def test_http_error_mapping(server):
    _srv, client, _hub = server
    # Missing target -> 404 missing_target.
    with pytest.raises(ServiceError) as exc:
        client.publish('east', 'bench-1', 200, [
            ('instruments', 999, {'x': 1}),
        ])
    assert exc.value.status == 404 and exc.value.code == 'missing_target'

    # Unknown site -> 404 unknown_site.
    with pytest.raises(ServiceError) as exc:
        client.publish('mars', 'bench-1', 1, [('instruments', 17, {})])
    assert exc.value.status == 404 and exc.value.code == 'unknown_site'

    # Invalid sequence -> 400 invalid_request.
    with pytest.raises(ServiceError) as exc:
        client.publish('east', 'bench-1', 0, [('instruments', 17, {})])
    assert exc.value.status == 400 and exc.value.code == 'invalid_request'

    # Duplicate target in one batch -> 400 duplicate_target.
    with pytest.raises(ServiceError) as exc:
        client.publish('east', 'bench-1', 201, [
            ('instruments', 17, {'a': 1}),
            ('instruments', 17, {'b': 2}),
        ])
    assert exc.value.status == 400 and exc.value.code == 'duplicate_target'


def test_client_publish_with_retry_retries_then_succeeds(server):
    _srv, client, _hub = server
    calls = {'n': 0}
    original = client.publish

    def flaky(site, workstation, seq, items):
        calls['n'] += 1
        if calls['n'] < 3:
            raise ServiceError(
                503, 'site_fenced', 'cutover',
                {'error': 'site_fenced', 'retryable': True},
            )
        return original(site, workstation, seq, items)

    client.publish = flaky  # type: ignore[method-assign]
    retries = []
    result = client.publish_with_retry(
        'west', 'bench-1', 300, [('instruments', 17, {'ok': True})],
        initial_backoff=0.001,
        on_retry=lambda attempt, exc: retries.append(attempt),
    )
    assert result.status == STATUS_COMMITTED
    assert calls['n'] == 3 and len(retries) == 2


def test_client_retry_gives_up_on_conflict(server):
    _srv, client, _hub = server
    client.publish('east', 'bench-1', 400, [('instruments', 17, {'v': 1})])
    with pytest.raises(ServiceError) as exc:
        client.publish_with_retry(
            'east', 'bench-1', 400,
            [('instruments', 17, {'v': 'different'})],
            max_wait=0.2, initial_backoff=0.001,
        )
    assert exc.value.status == 409


# ---------------------------------------------------------------------------
# Admin migration endpoint on the West service
# ---------------------------------------------------------------------------


def test_admin_migration_endpoint_moves_east_into_west(tmp_path):
    # East source service (old container topology).
    east_pdb = make_station(str(tmp_path / 'east-src.log'), 'east')
    east_pdb.acknowledge('bench-1', 42)
    east_hub = PublishHub({'east': east_pdb})
    east_srv = create_server(
        '127.0.0.1', 0, east_hub,
        source_registry=MigrationSessionRegistry(),
    )
    threading.Thread(target=east_srv.serve_forever, daemon=True).start()

    # West service initially hosts only west.
    west_pdb = make_station(str(tmp_path / 'west.log'), 'west')
    west_hub = PublishHub({'west': west_pdb})
    config_path = str(tmp_path / 'west-config.json')
    from tinydb.service import ServiceConfig
    config = ServiceConfig(
        host='127.0.0.1', port=0,
        sites={'west': {'journal': str(tmp_path / 'west.log'),
                        'source_json': str(tmp_path / 'west.log.base.json')}},
        config_path=config_path,
    )
    west_srv = create_server(
        '127.0.0.1', 0, west_hub, config=config,
        source_registry=MigrationSessionRegistry(),
    )
    threading.Thread(target=west_srv.serve_forever, daemon=True).start()
    west_client = StationClient(
        f'http://127.0.0.1:{west_srv.server_address[1]}', timeout=15
    )
    east_client = StationClient(
        f'http://127.0.0.1:{east_srv.server_address[1]}', timeout=15
    )
    assert west_client.wait_ready(10) and east_client.wait_ready(10)

    try:
        target_journal = str(tmp_path / 'west-data' / 'sites' / 'east' / 'pub.log')
        started = west_client._request(
            'POST', '/api/v1/admin/migrations',
            body={
                'site': 'east',
                'source_url': f'http://127.0.0.1:{east_srv.server_address[1]}',
                'target_journal': target_journal,
                'rate': None,
            },
        )
        job_id = started['job_id']
        assert started['phase'] == 'bootstrap'

        # East keeps serving writes while the migration runs.
        for seq in range(500, 510):
            east_client.publish('east', 'bench-5', seq, [
                ('instruments', 17, {'seq': seq}),
            ])

        # Wait for bootstrap, then cut over through the admin API.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            status = west_client._request(
                'GET', f'/api/v1/admin/migrations/{job_id}'
            )
            if status['bootstrap_done']:
                break
            time.sleep(0.02)
        report = west_client._request(
            'POST', f'/api/v1/admin/migrations/{job_id}/cutover'
        )
        assert report['verified'] is True
        assert report['site_id'] == 'east'
        assert report['source_final_version'] == report['target_final_version']

        # The West service now serves both stations on the same entry.
        site_names = {item['site'] for item in west_client.sites()}
        assert {'east', 'west'} <= site_names
        assert west_client.lookup('east', 'bench-1', 42).status == STATUS_ACKED
        assert west_client.lookup('east', 'bench-5', 509).status == STATUS_COMMITTED
        east_doc = west_client.read('east', [('instruments', 17)])[0]['document']
        assert east_doc == {'seq': 509}
        # West's own data is untouched and independent.
        assert west_client.lookup('west', 'bench-1', 42).version == 1
        assert west_client.read('west', [('instruments', 17)])[0]['document'] == {
            'name': 'west-42',
        }

        # The east source is fenced after the admin cutover.
        with pytest.raises(ServiceError) as exc:
            east_client.publish('east', 'bench-5', 600, [
                ('instruments', 17, {'seq': 600}),
            ])
        assert exc.value.status == 503 and exc.value.code == 'site_fenced'

        # The site layout was persisted for a service restart/reload.
        assert os.path.exists(config_path)
        persisted = json.load(open(config_path, encoding='utf-8'))
        assert 'east' in persisted['sites']
        assert os.path.exists(target_journal)
    finally:
        east_srv.shutdown()
        west_srv.shutdown()
        east_srv.server_close()
        west_srv.server_close()
        east_hub.close_all()
        west_hub.close_all()

    # Restart the West service from the persisted config: both stations come
    # back from their local journals without the East container.
    config2 = ServiceConfig.load(config_path)
    hub2, pdbs2 = __import__('tinydb.service', fromlist=['open_hub_from_config'])\
        .open_hub_from_config(config2)
    try:
        assert set(hub2.site_ids()) == {'east', 'west'}
        assert hub2.lookup('east', 'bench-1', 42).status == STATUS_ACKED
        assert hub2.lookup('east', 'bench-5', 509).version is not None
        assert hub2.read_documents('east', [('instruments', 17)])[0]['document'] \
            == {'seq': 509}
    finally:
        hub2.close_all()
