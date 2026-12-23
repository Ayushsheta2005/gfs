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
    m.current_term = term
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
