#!/usr/bin/env python3
"""Lease granting in the real master: who may grant, and with which version.

Chunk servers refuse a mutation whose version is lower than the newest they
have seen (test_chunk_mutations.py). That only fences off a replaced primary
if every new lease outranks every older one, whichever master granted it.
"""

import json
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gfs_pb2 as pb  # noqa: E402
import master as M  # noqa: E402

SERVERS = ('cs0', 'cs1', 'cs2')


def make_master(directory, name, term=1, peers=('127.0.0.1:1', '127.0.0.1:2')):
    m = M.MultiMasterGFS(master_id=name, port=0, peers=list(peers),
                         metadata_file=str(directory / name / 'metadata.json'))
    m.state = M.MasterState.LEADER
    m.current_term = m.led_term = term
    m.last_majority_ack = time.time()
    now = time.time()
    for s in SERVERS:
        m.chunk_servers[s] = M.ChunkServerInfo(
            server_id=s, address='127.0.0.1', port=1, available_space=1 << 30,
            chunks=set(), last_heartbeat=now)
    return m


def add_chunk(m):
    m.files['/f'] = M.FileMetadata('/f', ['c1'], 0, 1.0, 1.0)
    m.chunks['c1'] = M.ChunkMetadata('c1', 1, set(SERVERS), members=set(SERVERS))
    m.commit(M.OP_CREATE_FILE, filename='/f')
    m.commit(M.OP_ALLOCATE_CHUNK, filename='/f', chunk_index=0,
             chunk_handle='c1', chunk_version=1, members=sorted(SERVERS))


def request_lease(m):
    return M.MasterServiceServicer(m).RequestLease(
        pb.RequestLeaseRequest(chunk_handle=pb.ChunkHandle(handle='c1')), None)


def test_a_leader_out_of_touch_with_the_majority_grants_nothing(tmp_path):
    """It may have been replaced already and would be the last to know."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.last_majority_ack = time.time() - 2 * M.LEADER_LEASE_WINDOW
    assert not request_lease(m).success

    m.last_majority_ack = time.time()
    assert request_lease(m).success


def test_a_new_leaders_lease_outranks_leases_it_never_heard_of(tmp_path):
    """The old leader granted leases and died before telling anyone. If the
    new one counts on from the version it knows, both primaries hold the same
    version and no chunk server can tell them apart."""
    old = make_master(tmp_path, 'm1', term=1)
    add_chunk(old)
    synced = old._serialize_metadata()
    for _ in range(3):
        granted = request_lease(old).chunk_version
        old.chunks['c1'].lease_expiry = 0

    new = make_master(tmp_path, 'm2', term=2)
    new.apply_metadata_blob(synced, json.loads(synced)['version'])
    new.chunks['c1'].locations = set(SERVERS)
    assert request_lease(new).chunk_version > granted


def test_a_restarted_leader_does_not_reuse_a_version(tmp_path):
    m = make_master(tmp_path, 'm1', peers=())
    add_chunk(m)
    granted = request_lease(m).chunk_version
    m.oplog.close()

    again = make_master(tmp_path, 'm1', peers=())
    again.chunks['c1'].locations = set(SERVERS)
    assert request_lease(again).chunk_version > granted


def test_a_grant_that_fails_leaves_the_version_alone(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.chunks['c1'].locations = set()
    before = m.chunks['c1'].version
    assert not request_lease(m).success
    assert m.chunks['c1'].version == before


# ---------------------------------------------------- which replicas may serve
def report(m, server, version, handle='c1'):
    """A heartbeat. Returns the chunks the server is told to delete."""
    reply = M.MasterServiceServicer(m).Heartbeat(pb.HeartbeatRequest(
        server_id=server, server_address='127.0.0.1:1', available_space=1 << 30,
        chunks=[pb.ChunkHandle(handle=handle, version=version)]), None)
    return [c.handle for c in reply.chunks_to_delete]


def silence(m, *servers):
    for s in servers:
        m.chunk_servers[s].last_heartbeat = 0


def take_over(old, tmp_path, how):
    """The next leader, which knows what `old` logged, but no locations."""
    if how == 'sync':
        m = make_master(tmp_path, 'm2', term=2)
        blob = old._serialize_metadata()
        m.apply_metadata_blob(blob, json.loads(blob)['version'])
        return m
    if how == 'checkpoint':
        old.write_checkpoint()
    old.oplog.close()
    return make_master(tmp_path, 'm1', term=2)


def test_a_lease_needs_two_replicas(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    for s in SERVERS[1:]:
        m.chunk_servers[s].last_heartbeat = 0
    assert not request_lease(m).success


def test_a_replica_that_missed_a_lease_does_not_come_back(tmp_path):
    """It lacks what was confirmed without it. As primary it would append at
    its own shorter length and overwrite that everywhere."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    first = request_lease(m)
    m.chunk_servers['cs2'].last_heartbeat = 0
    second = request_lease(m)
    assert second.chunk_version > first.chunk_version
    assert {l.server_id for l in second.locations} == {'cs0', 'cs1'}

    report(m, 'cs2', first.chunk_version)
    assert m.chunks['c1'].locations == {'cs0', 'cs1'}
    report(m, 'cs2', second.chunk_version)          # copied again since
    assert m.chunks['c1'].locations == set(SERVERS)


@pytest.mark.parametrize('order', [(0, 1, 2), (2, 0, 1), (0, 2, 1)])
def test_a_new_leader_finds_the_stale_replica(tmp_path, order):
    """It never heard of the leases, so the versions reported have to tell."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.chunks['c1'].locations = set()
    m.chunks['c1'].members = {'cs1', 'cs2'}
    for i in order:
        report(m, SERVERS[i], (9, 9, 4)[i])
    assert m.chunks['c1'].locations == {'cs0', 'cs1'}
    assert {l.server_id for l in request_lease(m).locations} == {'cs0', 'cs1'}


def test_a_stale_replica_is_kept_until_there_are_enough_others(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    c = m.chunks['c1']
    c.version, c.locations, c.members = 5, {'cs0', 'cs1'}, {'cs0', 'cs1'}
    assert report(m, 'cs2', 4) == []
    m.chunk_servers['cs3'] = M.ChunkServerInfo('cs3', '127.0.0.1', 1, time.time(), 1, set())
    report(m, 'cs3', 5)
    assert report(m, 'cs2', 4) == ['c1']


def test_a_failed_attempt_gets_a_newer_lease_without_the_failed_replica(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    for i, s in enumerate(SERVERS):
        m.chunk_servers[s].port = 10 + i
    first = request_lease(m)
    assert request_lease(m).chunk_version == first.chunk_version

    def retry(failed_servers=()):
        return M.MasterServiceServicer(m).RequestLease(pb.RequestLeaseRequest(
            chunk_handle=pb.ChunkHandle(handle='c1'),
            failed_version=first.chunk_version, failed_servers=failed_servers), None)
    second = retry(['127.0.0.1:11'])
    assert second.chunk_version > first.chunk_version
    assert {l.server_id for l in second.locations} == {'cs0', 'cs2'}
    # Another client that failed under the same old lease uses the new one.
    assert retry().chunk_version == second.chunk_version


@pytest.mark.parametrize('how', ['sync', 'log', 'checkpoint'])
def test_stale_replicas_that_report_first_are_not_believed(tmp_path, how):
    """After a failover, two servers that had been away came back before the
    ones that held the latest writes. The new leader served their old data,
    gave them a lease, and had the up-to-date copies deleted."""
    old = make_master(tmp_path, 'm1')
    add_chunk(old)
    v1 = request_lease(old).chunk_version
    silence(old, 'cs1', 'cs2')
    for s in ('cs3', 'cs4'):                # two copies are made instead
        report(old, s, v1)
    v2 = request_lease(old).chunk_version   # and confirm the next writes
    assert old.chunks['c1'].members == {'cs0', 'cs3', 'cs4'}

    new = take_over(old, tmp_path, how)
    for s in ('cs1', 'cs2'):
        assert report(new, s, v1) == []
    assert not new.chunks['c1'].locations
    assert not request_lease(new).success
    for s in ('cs0', 'cs3', 'cs4'):
        assert report(new, s, v2) == []
    assert {l.server_id for l in request_lease(new).locations} == {'cs0', 'cs3', 'cs4'}
    assert report(new, 'cs1', v1) == ['c1']


def test_one_server_ahead_does_not_hide_the_others(tmp_path):
    """Only cs0 saw the last mutation, so it was not confirmed. The others
    are complete, and cs0 may never come back."""
    old = make_master(tmp_path, 'm1')
    add_chunk(old)
    v1 = request_lease(old).chunk_version
    old.chunks['c1'].lease_expiry = 0
    v2 = request_lease(old).chunk_version
    new = take_over(old, tmp_path, 'sync')
    for server, version in (('cs0', v2), ('cs1', v1), ('cs2', v1)):
        report(new, server, version)
    assert new.chunks['c1'].locations == set(SERVERS)


def test_a_copy_made_under_a_new_leader_is_accepted(tmp_path):
    """Its version has to be the lease's, even if no replica has it yet."""
    old = make_master(tmp_path, 'm1')
    add_chunk(old)
    v1 = request_lease(old).chunk_version
    old.chunks['c1'].lease_expiry = 0
    request_lease(old)
    new = take_over(old, tmp_path, 'sync')
    report(new, 'cs0', v1)
    report(new, 'cs1', v1)
    silence(new, 'cs2')
    M.MasterServiceServicer(new).Heartbeat(pb.HeartbeatRequest(
        server_id='cs3', server_address='127.0.0.1:1', available_space=1 << 30), None)
    new.replication.plan(new.chunks, new.chunk_servers, new.live_chunk_servers())
    reply = M.MasterServiceServicer(new).Heartbeat(pb.HeartbeatRequest(
        server_id='cs3', server_address='127.0.0.1:1', available_space=1 << 30), None)
    [task] = reply.replication_tasks
    report(new, 'cs3', task.chunk_version)
    assert new.chunks['c1'].locations == {'cs0', 'cs1', 'cs3'}


def test_metadata_from_before_members_were_logged_still_works(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.chunks['c1'].locations, m.chunks['c1'].members = set(), set()
    for s in SERVERS:
        report(m, s, 0)
    assert request_lease(m).success


def test_a_lease_outranks_what_the_servers_report(tmp_path):
    """If every master restarted, the term can start again below the versions
    that the chunk servers have on disk."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    ahead = 7 * M.LEASE_VERSIONS_PER_TERM
    for s in SERVERS:
        report(m, s, ahead)
    assert request_lease(m).chunk_version > ahead


def test_a_failed_attempt_gets_a_newer_lease(tmp_path):
    """Also when every replica is still there: one of them may have applied
    the mutation, or be fenced because it was copied."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    first = request_lease(m)
    second = M.MasterServiceServicer(m).RequestLease(pb.RequestLeaseRequest(
        chunk_handle=pb.ChunkHandle(handle='c1'),
        failed_version=first.chunk_version), None)
    assert second.chunk_version > first.chunk_version
    assert len(second.locations) == 3


def test_the_lease_version_comes_from_the_term_that_was_won(tmp_path):
    """current_term may already be the successor's."""
    m = make_master(tmp_path, 'm1', term=3)
    add_chunk(m)
    m.current_term = 4
    assert request_lease(m).chunk_version < 4 * M.LEASE_VERSIONS_PER_TERM


def test_a_leader_that_may_be_replaced_orders_no_deletions(tmp_path):
    """Its successor may have created the chunk it does not know."""
    m = make_master(tmp_path, 'm1')
    m.last_majority_ack = 0
    assert report(m, 'cs0', 1, handle='unknown') == []
    m.last_majority_ack = time.time()
    assert report(m, 'cs0', 1, handle='unknown') == ['unknown']


def test_a_lease_ends_when_a_secondary_dies(tmp_path):
    """The primary is fine, but not every member can confirm any more."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    first = request_lease(m)
    secondary = next(s for s in SERVERS if s != first.primary_server)
    silence(m, secondary)
    second = request_lease(m)
    assert second.chunk_version > first.chunk_version
    assert second.primary_server == first.primary_server
    assert secondary not in {l.server_id for l in second.locations}


def test_a_copy_outranks_a_lease_this_leader_never_heard_of(tmp_path):
    """Otherwise it is not fenced against that lease's writer."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    silence(m, 'cs2')
    ahead = 5 * M.LEASE_VERSIONS_PER_TERM
    for s in ('cs0', 'cs1'):
        report(m, s, ahead)
    heartbeat = pb.HeartbeatRequest(server_id='cs3', server_address='127.0.0.1:1',
                                    available_space=1 << 30)
    service = M.MasterServiceServicer(m)
    service.Heartbeat(heartbeat, None)
    m.replication.plan(m.chunks, m.chunk_servers, m.live_chunk_servers())
    [task] = service.Heartbeat(heartbeat, None).replication_tasks
    assert task.chunk_version == ahead


def test_the_members_of_a_new_chunk_are_logged(tmp_path):
    m = make_master(tmp_path, 'm1', peers=())
    service = M.MasterServiceServicer(m)
    assert service.CreateFile(pb.CreateFileRequest(filename='/g'), None).success
    handle = service.AllocateChunk(pb.AllocateChunkRequest(
        filename='/g', chunk_index=0), None).chunk_handle.handle
    m.oplog.close()
    again = make_master(tmp_path, 'm1', peers=())
    assert again.chunks[handle].members == set(SERVERS)


@pytest.mark.parametrize('how', ['sync', 'log', 'checkpoint'])
def test_a_chunk_that_was_never_written_survives_a_new_leader(tmp_path, how):
    """No server has a file yet, so none reports it. It had no locations, and
    every write to the file was refused from then on."""
    old = make_master(tmp_path, 'm1')
    add_chunk(old)
    new = take_over(old, tmp_path, how)
    for s in SERVERS:
        report(new, s, 1, handle='another')
    assert {l.server_id for l in request_lease(new).locations} == set(SERVERS)


def test_a_never_written_chunk_is_not_forgotten_by_its_leader(tmp_path):
    """The client died after the allocation. Another one writes later."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.chunks['c1'].last_modified = 0
    for s in SERVERS:
        report(m, s, 1, handle='another')
    assert request_lease(m).success


def test_a_server_without_the_file_is_not_listed_once_another_has_it(tmp_path):
    """A lease that this leader never heard of may have left it out."""
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.chunks['c1'].locations = set()
    report(m, 'cs0', 1, handle='another')
    report(m, 'cs1', 9)
    assert m.chunks['c1'].locations == {'cs1'}
    report(m, 'cs0', 1, handle='another')
    assert m.chunks['c1'].locations == {'cs1'}
