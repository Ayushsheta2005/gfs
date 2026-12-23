#!/usr/bin/env python3
"""Mutation order on the chunk servers: three real chunk servers talking gRPC
to each other in one process, with the test playing client and master.

The guarantee under test: all replicas that apply the mutations of a chunk
apply them in one order, chosen by the current primary, and a primary that has
been replaced cannot slip a mutation in.
"""

import os
import sys
import threading
import time
import uuid
from concurrent import futures

import grpc
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import chunk_server as CS  # noqa: E402
import gfs_pb2 as pb  # noqa: E402
import gfs_pb2_grpc as rpc  # noqa: E402
from cluster import free_port  # noqa: E402

CHUNK = 'chunk_test'
HANDLE = pb.ChunkHandle(handle=CHUNK)


class Server:
    def __init__(self, name, directory):
        self.port = free_port()
        self.core = CS.GFSChunkServer(server_id=name, port=self.port,
                                      storage_dir=str(directory), log_level='ERROR')
        self.grpc = grpc.server(futures.ThreadPoolExecutor(64),
                                options=CS.GRPC_SERVER_OPTIONS)
        rpc.add_ChunkServerServiceServicer_to_server(
            CS.ChunkServerServiceServicer(self.core), self.grpc)
        self.grpc.add_insecure_port(f'127.0.0.1:{self.port}')
        self.grpc.start()
        self.channel = grpc.insecure_channel(f'127.0.0.1:{self.port}')
        self.stub = rpc.ChunkServerServiceStub(self.channel)
        self.location = pb.ChunkLocation(server_id=name, address='127.0.0.1', port=self.port)

    def data(self):
        with open(self.core.get_chunk_path(CHUNK), 'rb') as f:
            return f.read()

    def push(self, data):
        data_id = uuid.uuid4().hex
        self.stub.PushData(pb.PushDataRequest(data=data, data_id=data_id))
        return data_id

    def write(self, data, secondaries, version=1, offset=0):
        """What a client sends to the primary the master named."""
        return self.stub.WriteChunk(pb.WriteChunkRequest(
            chunk_handle=HANDLE, offset=offset, lease_id=self.push(data),
            secondary_locations=[s.location for s in secondaries],
            chunk_version=version))

    def append(self, data, secondaries, version=1):
        data_id = self.push(data)
        return self.stub.AppendChunk(pb.AppendChunkRequest(
            chunk_handle=HANDLE, lease_id=data_id, data_id=data_id, version=version,
            secondary_locations=[f'127.0.0.1:{s.port}' for s in secondaries]))


@pytest.fixture
def servers(tmp_path):
    out = [Server(f's{i}', tmp_path / f's{i}') for i in range(3)]
    yield out
    for s in out:
        s.channel.close()
        s.grpc.stop(0)


def in_parallel(n, fn):
    with futures.ThreadPoolExecutor(n) as pool:
        return list(pool.map(fn, range(n)))


# ------------------------------------------------------------------- order
def test_concurrent_appends_are_all_kept_at_the_offset_reported(servers):
    """Two appends that both read the chunk size before either wrote got the
    same offset, and one silently replaced the other."""
    a, b, c = servers

    def client(i):
        out = []
        for j in range(25):
            record = f'<{i}-{j:03d}>'.encode()
            r = a.append(record, [b, c])
            assert r.success, r.message
            out.append((r.offset, record))
        return out

    acked = sum(in_parallel(8, client), [])
    for server in servers:
        data = server.data()
        assert len(data) == sum(len(record) for _, record in acked)
        assert all(data[at:at + len(record)] == record for at, record in acked)


def test_concurrent_overwrites_leave_identical_replicas(servers):
    a, b, c = servers
    for _ in range(15):
        in_parallel(8, lambda i: a.write(bytes([65 + i]) * 50_000, [b, c]))
        assert a.data() == b.data() == c.data()


def test_a_forward_that_arrives_late_is_refused(servers):
    """The primary stops waiting for a slow secondary after 10 s and moves
    on. The slow forward may still arrive, after a newer one."""
    def forward(serial, data):
        return servers[1].stub.WriteChunk(pb.WriteChunkRequest(
            chunk_handle=HANDLE, offset=0, data=data,
            lease_id=f'secondary_write_{serial}', chunk_version=1))

    assert forward(8, b'newer').success
    assert not forward(7, b'older').success
    assert servers[1].data() == b'newer'


def test_a_restarted_primary_continues_after_its_old_serials(servers, tmp_path):
    """Serials live in memory. If they restarted at 1, every secondary would
    refuse the primary until its lease ran out."""
    before = servers[0].core.get_next_serial()
    again = CS.GFSChunkServer(server_id='s0', port=1, log_level='ERROR',
                              storage_dir=str(tmp_path / 's0'))
    assert again.get_next_serial() > before


# ----------------------------------------------------------------- fencing
def test_a_replaced_primary_is_refused(servers):
    a, b, c = servers
    assert a.write(b'first', [b, c], version=1).success
    assert b.write(b'NEWER', [a, c], version=2).success
    assert not a.write(b'stale', [b, c], version=1).success
    assert not a.append(b'stale', [b, c], version=1).success
    assert [s.data() for s in servers] == [b'NEWER'] * 3


def test_one_secondary_that_knows_a_newer_version_is_enough_to_refuse(servers):
    """The replaced primary may not have heard of its successor. One ack is
    normally enough for success, but not when the other secondary says the
    lease has moved on."""
    a, b, c = servers
    assert b.write(b'NEWER', [], version=2).success       # a and c know nothing
    r = a.write(b'stale', [b, c], version=1)
    assert not r.success and 'stale' in r.message
    assert b.data() == b'NEWER'


def test_two_primaries_forwarding_to_each_other_do_not_deadlock(servers):
    """Each holds its own lock on the chunk while waiting for the other."""
    a, b, c = servers
    for round_ in range(5):
        old, new = 2 * round_ + 1, 2 * round_ + 2
        jobs = [lambda: a.write(b'a' * 1000, [b, c], version=old),
                lambda: b.write(b'b' * 1000, [a, c], version=new)] * 4
        started = time.time()
        results = in_parallel(8, lambda i: jobs[i]())
        assert time.time() - started < 5, 'forwards waited out their timeout'
        assert any(r.success for r in results[1::2])
        assert b.write(b'end', [a, c], version=new).success
        assert a.data() == b.data() == c.data()


# ------------------------------------------------------------- full chunks
def test_padding_a_full_chunk_does_not_block_the_server(servers, monkeypatch):
    """chunk_lock guards every chunk on the server. Padding used to hold it
    while calling the secondaries, so two servers padding towards each other
    waited for one another until the calls timed out."""
    monkeypatch.setattr(CS, 'CHUNK_SIZE', 100)
    a, b, c = servers
    assert a.append(b'x' * 90, [b, c]).success
    assert a.append(b'fits', [b, c]).offset == 90

    def slow_pad(*args, real=b.core.write_chunk_data):
        time.sleep(1)
        return real(*args)
    monkeypatch.setattr(b.core, 'write_chunk_data', slow_pad)
    pool = futures.ThreadPoolExecutor(1)
    padding = pool.submit(a.append, b'does not fit', [b, c])
    time.sleep(0.3)
    started = time.time()
    with a.core.chunk_lock:
        waited = time.time() - started
    r = padding.result()
    assert waited < 0.3
    assert not r.success and 'Chunk full' in r.message
    assert a.data() == b.data() == c.data() == b'x' * 90 + b'fits' + b'\0' * 6
