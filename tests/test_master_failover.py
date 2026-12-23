#!/usr/bin/env python3
"""Elections and metadata hand-over between three real masters.

They run in one process and call each other's handlers directly, so a test
decides who can reach whom and when.
"""

import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gfs_pb2 as pb  # noqa: E402
import master as M  # noqa: E402


class Peer:
    """What connect_to_peer returns: the election service of a master."""

    def __init__(self, cluster, name):
        self._cluster, self._name = cluster, name

    def __getattr__(self, rpc):
        def call(request, timeout=None):
            if self._name in self._cluster.down:
                raise RuntimeError('unreachable')
            service = M.MasterElectionServiceServicer(self._cluster[self._name])
            return getattr(service, rpc)(request, None)
        return call


class Cluster(dict):
    def __init__(self, directory):
        self.down = set()
        for name in 'ABC':
            self[name] = m = M.MultiMasterGFS(
                master_id=name, port=0, peers=[],
                metadata_file=str(directory / name / 'metadata.json'))
            m.peers = {p: M.MasterPeer(p, 'x', 1) for p in 'ABC' if p != name}
            m.connect_to_peer = (lambda peer, me=name:
                                 None if me in self.down else Peer(self, peer))

    def elect(self, name):
        for m in self.values():             # a real timeout has passed
            m.last_leader_heartbeat = 0
        self[name].start_election()
        self.wait(lambda: self[name].is_leader() and self[name].has_leader_lease())

    @staticmethod
    def wait(condition):
        deadline = time.time() + 5
        while not condition():
            assert time.time() < deadline, 'timed out'
            time.sleep(0.01)

    def create(self, name, path):
        return M.MasterServiceServicer(self[name]).CreateFile(
            pb.CreateFileRequest(filename=path), None).success


@pytest.fixture
def cluster(tmp_path):
    return Cluster(tmp_path)


def test_an_old_leader_does_not_bring_back_its_own_history(cluster):
    """Versions used to be a plain counter. A leader that had logged more
    operations alone looked newer than its successor, refused its updates, and
    replaced confirmed files when it won again."""
    a, b, c = cluster['A'], cluster['B'], cluster['C']
    cluster.elect('A')
    cluster.down.add('A')
    for i in range(5):                      # logged by A and sent to nobody
        a.commit(M.OP_CREATE_FILE, filename=f'/only-on-a{i}')
    cluster.elect('C')
    assert cluster.create('C', '/majority')
    cluster.wait(lambda: '/majority' in b.files)
    cluster.down.discard('A')
    c.send_heartbeats_to_peers()
    cluster.wait(lambda: a.leader_id == 'C')
    c.sync_metadata_to_peers()
    cluster.wait(lambda: '/majority' in a.files)
    cluster.down.add('C')
    cluster.elect('B')
    assert '/majority' in b.files


def test_a_leader_without_a_majority_confirms_nothing(cluster):
    cluster.elect('A')
    assert cluster.create('A', '/a')
    cluster.down |= {'B', 'C'}
    time.sleep(M.LEADER_LEASE_WINDOW + 0.1)
    assert not cluster.create('A', '/b')


def test_an_operation_that_outlives_the_leadership_is_not_confirmed(cluster):
    a = cluster['A']
    cluster.elect('A')
    answer = []
    with a.metadata_lock:
        t = threading.Thread(target=lambda: answer.append(cluster.create('A', '/late')))
        t.start()
        time.sleep(0.2)                     # past the first check, at the lock
        M.MasterElectionServiceServicer(a).SendHeartbeat(pb.MasterHeartbeatRequest(
            master_id='C', term=a.current_term + 1, is_primary=True), None)
    t.join()
    assert answer == [False]
    # Nor may it look like part of the new leader's history.
    assert a.metadata_version < a.current_term * M.LEASE_VERSIONS_PER_TERM


def test_no_vote_against_a_leader_that_was_just_heard(cluster):
    """The leader counts on this master not to help replace it for a while."""
    a, b = cluster['A'], cluster['B']
    cluster.elect('A')
    request = pb.ElectionRequest(candidate_id='C', term=a.current_term + 1)
    votes = M.MasterElectionServiceServicer(b)
    assert not votes.RequestVote(request, None).vote_granted
    assert b.current_term == a.current_term
    b.last_leader_heartbeat = 0
    assert votes.RequestVote(request, None).vote_granted


def test_a_slow_answer_does_not_extend_the_leaders_lease(cluster):
    a = cluster['A']
    cluster.elect('A')
    time.sleep(M.LEADER_LEASE_WINDOW + 0.1)
    assert not a.has_leader_lease()
    real = Peer(cluster, 'B')

    class Slow:
        def SendHeartbeat(self, request, timeout=None):
            response = real.SendHeartbeat(request)
            time.sleep(M.LEADER_LEASE_WINDOW + 0.1)
            return response
    a.connect_to_peer = lambda peer: Slow()
    a._send_heartbeat_to_peer('B', a.current_term)
    assert not a.has_leader_lease()


def test_a_replaced_leaders_last_heartbeats_keep_their_old_term(cluster):
    """Sent in the new term, they made the new leader step down."""
    a, c = cluster['A'], cluster['C']
    cluster.elect('A')
    released, real = threading.Event(), a.connect_to_peer
    a.connect_to_peer = lambda peer: (released.wait(5), real(peer))[1]
    a.send_heartbeats_to_peers()
    cluster.elect('C')
    released.set()
    time.sleep(0.2)
    assert c.state == M.MasterState.LEADER
