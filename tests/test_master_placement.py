#!/usr/bin/env python3
"""What the master believes about replica locations, driven through its real
RPC handlers but without a network.

Locations come from heartbeats, and a heartbeat can cross with another event
in flight: a chunk that was just allocated is not on any disk yet, and a
replica that was just retired by erasure coding still is.
"""

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gfs_pb2 as pb  # noqa: E402
import master as M  # noqa: E402

SERVERS = ['cs0', 'cs1', 'cs2']


@pytest.fixture
def servicer(tmp_path):
    m = M.MultiMasterGFS(master_id='m0', port=0,
                         metadata_file=str(tmp_path / 'metadata.json'))
    m.state = M.MasterState.LEADER
    sv = M.MasterServiceServicer(m)
    for s in SERVERS:
        heartbeat(sv, s, [])
    return sv


def heartbeat(sv, server_id, chunks, shards=()):
    return sv.Heartbeat(pb.HeartbeatRequest(
        server_id=server_id, server_address=f'127.0.0.1:{9100 + int(server_id[2:])}',
        available_space=1 << 30,
        chunks=[pb.ChunkHandle(handle=h) for h in chunks],
        shards=shards), None)


def allocate(sv, path='/f'):
    assert sv.CreateFile(pb.CreateFileRequest(filename=path), None).success
    r = sv.AllocateChunk(pb.AllocateChunkRequest(filename=path, chunk_index=0), None)
    assert r.success, r.message
    return r.chunk_handle.handle


def test_a_heartbeat_between_allocation_and_first_write_keeps_the_location(servicer):
    """The chunk is not on disk until the client writes it. A heartbeat that
    lands in that gap does not list it, and that must not be read as 'this
    server lost the chunk' -- the write that follows would have no replicas."""
    handle = allocate(servicer)
    for s in SERVERS:
        heartbeat(servicer, s, [])

    lease = servicer.RequestLease(
        pb.RequestLeaseRequest(chunk_handle=pb.ChunkHandle(handle=handle)), None)
    assert lease.success, lease.message
    assert {l.server_id for l in lease.locations} == set(SERVERS)


def test_a_server_that_lost_a_chunk_is_dropped_once_the_chunk_is_not_new(servicer):
    """The other half: the grace period must end, or a lost replica would
    never be noticed and never be re-replicated."""
    handle = allocate(servicer)
    for s in SERVERS:
        heartbeat(servicer, s, [handle])
    servicer.master.chunks[handle].last_modified -= 3600

    heartbeat(servicer, 'cs1', [])
    assert servicer.master.chunks[handle].locations == {'cs0', 'cs2'}
