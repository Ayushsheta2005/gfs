#!/usr/bin/env python3
"""Writes and appends against a real cluster, with several clients at once and
with the leader failing half-way. The ordering rules themselves are tested in
test_chunk_mutations.py and test_leases.py; this checks the whole path.
"""

import os
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gfs_pb2 as pb  # noqa: E402
import gfs_pb2_grpc as rpc  # noqa: E402
from client import MultiMasterGFSClient  # noqa: E402
from cluster import LocalCluster  # noqa: E402

pytestmark = pytest.mark.slow


@pytest.fixture
def cluster():
    c = LocalCluster(masters=3, chunkservers=3, log_level='WARNING')
    c.start()
    yield c
    c.destroy()


def await_new_leader(cluster):
    """A new leader cannot name a chunk's replicas until the chunk servers have
    reported to it (ADR-001), so being elected is not enough."""
    cluster.await_leader(timeout=60)
    cluster.await_condition(
        lambda s: s['live_chunkservers'] == 3 and s['under_replicated'] == 0,
        timeout=60)


def test_every_acknowledged_append_can_be_read_back(cluster):
    """Several clients append to one new file, starting together so that they
    also race to allocate its first chunk."""
    assert cluster.client().create_file('/shared.log')

    def appender(i):
        client = MultiMasterGFSClient(cluster.all_master_addresses)
        records = [f'<{i}-{j:03d}>'.encode() for j in range(20)]
        return [r for r in records if client.append_file('/shared.log', r)]

    with ThreadPoolExecutor(6) as pool:
        acked = sum(pool.map(appender, range(6)), [])

    assert len(acked) == 120
    data = cluster.client().read_file('/shared.log')
    missing = [r for r in acked if r not in data]
    assert not missing, f'{len(missing)} acknowledged records lost: {missing[:5]}'


def test_a_write_survives_the_leader_dying_before_the_size_update(cluster, monkeypatch):
    """The data is on the replicas and the leader dies before it hears how
    long the chunk now is. This used to return success and read back empty."""
    client = cluster.client()
    assert client.create_file('/f')
    real, killed = client.get_master_stub, []

    def stub_that_kills_the_leader(address):
        stub = real(address)
        if stub and not killed:
            update = stub.UpdateChunkSize

            def die_first(request, **kw):
                if not killed:
                    killed.append(cluster.kill_leader())
                return update(request, **kw)
            monkeypatch.setattr(stub, 'UpdateChunkSize', die_first)
        return stub
    monkeypatch.setattr(client, 'get_master_stub', stub_that_kills_the_leader)

    ok = client.write_file('/f', b'payload', 0)

    assert killed, 'the leader was never killed'
    await_new_leader(cluster)
    data = cluster.client().read_file('/f')
    if ok:
        assert data == b'payload'


def test_writes_continue_under_a_new_leader(cluster):
    """The old leader is frozen, not killed: its leases are still running.
    The new one must name primaries that every chunk server accepts, and what
    was written before must still be there."""
    client = cluster.client()
    names = [f'/w{i}' for i in range(4)]
    for name in names:
        assert client.create_file(name)
        assert client.write_file(name, b'old' * 100, 0)

    frozen = cluster.leader()
    frozen.pause()
    try:
        await_new_leader(cluster)
        after = MultiMasterGFSClient(
            [a for a in cluster.all_master_addresses if a != frozen.address])
        for name in names:
            assert after.write_file(name, b'new', 0), name
            assert after.read_file(name) == b'new' + (b'old' * 100)[3:]
    finally:
        frozen.resume()
