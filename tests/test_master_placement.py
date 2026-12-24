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


# ------------------------------------------------- erasure-coded chunks
@pytest.fixture
def converted(servicer):
    """A chunk whose shards have all landed and whose replicas the master has
    just retired. cs0..cs2 still have the whole replica on disk: they learn
    about the deletion from the reply to their *next* heartbeat."""
    m = servicer.master
    handle = allocate(servicer)
    for s in SERVERS:
        heartbeat(servicer, s, [handle])
    m.ec_enabled = True
    m.ec.k, m.ec.m = 2, 1
    m.ec._encoding[handle] = ('cs0', float('inf'))
    for i, s in enumerate(SERVERS):
        heartbeat(servicer, s, [handle], shards=[shard(handle, i, s)])
    m._run_ec_cycle(m.live_chunk_servers())
    assert m.chunks[handle].locations == set()
    return servicer, handle


def shard(handle, index, server_id):
    return pb.ShardLocation(server_id=server_id, shard_index=index,
                            chunk_handle=handle, original_length=10,
                            data_shards=2, parity_shards=1)


def test_a_retired_replica_does_not_come_back_as_a_location(converted):
    """The heartbeat that carries the delete order back still lists the
    replica. Recording it again sent clients to a copy that was gone a moment
    later -- and if that server then died, for good."""
    servicer, handle = converted
    reply = heartbeat(servicer, 'cs0', [handle], shards=[shard(handle, 0, 'cs0')])

    assert [h.handle for h in reply.chunks_to_delete] == [handle]
    assert servicer.master.chunks[handle].locations == set()
    r = servicer.GetChunkLocations(pb.GetChunkLocationsRequest(
        chunk_handle=pb.ChunkHandle(handle=handle)), None)
    assert not r.locations and len(r.ec.shards) == 3


def test_a_retired_replica_is_deleted_even_if_the_first_order_was_lost(converted):
    """The order is dequeued when it is sent, so a lost reply must not leave
    the replica on disk for ever."""
    servicer, handle = converted
    mine = [shard(handle, 0, 'cs0')]
    heartbeat(servicer, 'cs0', [handle], shards=mine)
    again = heartbeat(servicer, 'cs0', [handle], shards=mine)
    assert [h.handle for h in again.chunks_to_delete] == [handle]


def test_two_clients_allocating_the_same_chunk_get_the_same_one(servicer):
    """Two first appends to an empty file both see no chunks and both ask for
    index 0. The second answer used to replace the first in the file's chunk
    list, and everything written to the first chunk was orphaned."""
    first = allocate(servicer)
    second = servicer.AllocateChunk(
        pb.AllocateChunkRequest(filename='/f', chunk_index=0), None)
    assert second.success
    assert second.chunk_handle.handle == first
    assert {l.server_id for l in second.locations} == set(SERVERS)
    assert servicer.master.files['/f'].chunks == [first]


@pytest.mark.parametrize('checkpoint', [False, True])
def test_a_retirement_is_remembered_after_a_restart(converted, tmp_path, checkpoint):
    """A server that was away during the conversion comes back to a new
    leader. Its old replica was listed, and preferred to the shards."""
    old, handle = converted
    if checkpoint:
        old.master.write_checkpoint()
    old.master.oplog.close()
    m = M.MultiMasterGFS(master_id='m0', port=0,
                         metadata_file=str(tmp_path / 'metadata.json'))
    m.state = M.MasterState.LEADER
    servicer = M.MasterServiceServicer(m)
    reply = heartbeat(servicer, 'cs0', [handle])
    assert m.chunks[handle].locations == set()
    assert [h.handle for h in reply.chunks_to_delete] == [handle]
