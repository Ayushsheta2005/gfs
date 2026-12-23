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
    m.chunks['c1'] = M.ChunkMetadata('c1', 1, set(SERVERS))
    m.commit(M.OP_CREATE_FILE, filename='/f')
    m.commit(M.OP_ALLOCATE_CHUNK, filename='/f', chunk_index=0,
             chunk_handle='c1', chunk_version=1)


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
def report(m, server, version):
    M.MasterServiceServicer(m).Heartbeat(pb.HeartbeatRequest(
        server_id=server, server_address='127.0.0.1:1', available_space=1 << 30,
        chunks=[pb.ChunkHandle(handle='c1', version=version)]), None)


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
    for i in order:
        report(m, SERVERS[i], (9, 9, 4)[i])
    assert m.chunks['c1'].locations == {'cs0', 'cs1'}
    assert {l.server_id for l in request_lease(m).locations} == {'cs0', 'cs1'}


def test_a_stale_replica_is_kept_until_there_are_enough_others(tmp_path):
    m = make_master(tmp_path, 'm1')
    add_chunk(m)
    m.leased['c1'] = {'cs0', 'cs1'}
    m.chunks['c1'].version, m.chunks['c1'].locations = 5, {'cs0', 'cs1'}
    report(m, 'cs2', 4)
    assert not m.replication.deletions_for('cs2')
    m.chunk_servers['cs3'] = M.ChunkServerInfo('cs3', '127.0.0.1', 1, time.time(), 1, set())
    report(m, 'cs3', 5)
    # Queued now and handed out with the same reply.
    r = M.MasterServiceServicer(m).Heartbeat(pb.HeartbeatRequest(
        server_id='cs2', server_address='127.0.0.1:1', available_space=1,
        chunks=[pb.ChunkHandle(handle='c1', version=4)]), None)
    assert [c.handle for c in r.chunks_to_delete] == ['c1']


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
