#!/usr/bin/env python3
"""Metadata operations through the master's real RPC handlers, in process:
sizes, locking between the servicers, and the checkpoint against live traffic.
"""

import os
import sys
import threading

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gfs_pb2 as pb  # noqa: E402
import master as M  # noqa: E402


def make_master(tmp_path, peers=None):
    return M.MultiMasterGFS(master_id='m0', port=0, peers=peers,
                            metadata_file=str(tmp_path / 'metadata.json'))


@pytest.fixture
def leader(tmp_path):
    m = make_master(tmp_path)
    m.state = M.MasterState.LEADER
    return m


def add_file_with_chunks(m, path, sizes):
    """A file whose chunks already have the given sizes."""
    with m.metadata_lock:
        fm = M.FileMetadata(path, [], sum(sizes), 1.0, 1.0)
        for i, size in enumerate(sizes):
            handle = f'chunk_{path.strip("/")}_{i}'
            m.chunks[handle] = M.ChunkMetadata(handle, 1, set(), size=size)
            fm.chunks.append(handle)
        m.files[path] = fm
    return fm.chunks


def update_chunk_size(m, handle, size):
    r = M.MasterServiceServicer(m).UpdateChunkSize(pb.UpdateChunkSizeRequest(
        chunk_handle=pb.ChunkHandle(handle=handle), size=size), None)
    assert r.success, r.message


# ------------------------------------------------------------------- sizes
def test_overwriting_the_start_of_a_chunk_does_not_shrink_the_file(leader, tmp_path):
    """The client reports offset+length of its write, which for an overwrite
    is less than what the chunk already holds. Taking it literally hid the
    rest of the file from every reader."""
    [handle] = add_file_with_chunks(leader, '/a', [1000])
    leader.write_checkpoint()

    update_chunk_size(leader, handle, 5)

    assert leader.chunks[handle].size == 1000
    assert leader.files['/a'].size == 1000
    leader.oplog.close()
    assert make_master(tmp_path).files['/a'].size == 1000


def test_file_size_counts_padded_and_missing_chunks_as_full(leader):
    """A read turns a file offset into chunk index offset // CHUNK_SIZE. When
    an append does not fit, the primary pads the chunk to the end on disk,
    and the master is not told. Adding up recorded chunk sizes then gave a
    file size that cut off the end of the next chunk's data."""
    _, last = add_file_with_chunks(leader, '/log', [M.CHUNK_SIZE - 7, 0])

    update_chunk_size(leader, last, 100)

    assert leader.files['/log'].size == M.CHUNK_SIZE + 100


# ------------------------------------------------------------------- locks
def test_a_status_request_during_a_metadata_sync_does_not_deadlock(tmp_path):
    """A follower's SyncMetadata holds state_lock and wants metadata_lock.
    Heartbeat, GetClusterStatus and the background loop hold metadata_lock
    and ask is_leader(). If that asks for state_lock, neither can finish and
    the follower never answers -- or votes -- again."""
    m = make_master(tmp_path, peers=['127.0.0.1:1', '127.0.0.1:2'])
    answered = threading.Event()

    def holds_metadata_lock_then_asks():
        with m.metadata_lock:
            ready.set()
            syncing.wait(5)
            m.is_leader()
            answered.set()

    ready, syncing = threading.Event(), threading.Event()
    threading.Thread(target=holds_metadata_lock_then_asks, daemon=True).start()
    ready.wait(5)
    with m.state_lock:              # what SyncMetadata holds at this point
        syncing.set()
        assert answered.wait(3), 'is_leader() blocked on state_lock'


# ------------------------------------------------ checkpoint vs. live traffic
class Crash(BaseException):
    """The process dies here. Not an Exception, so no handler swallows it."""


def crash_when(monkeypatch, target, name, before=None, after=None):
    """Make target.name die just before, or just after, a matching call."""
    real = getattr(target, name)

    def wrapper(*args, **kwargs):
        if before and before(*args):
            raise Crash
        result = real(*args, **kwargs)
        if after and after(*args):
            raise Crash
        return result
    monkeypatch.setattr(target, name, wrapper)


def is_segment(src, dst=None):
    return os.path.basename(dst or src).startswith('oplog.0')


def is_checkpoint(src, dst):
    return os.path.basename(dst).startswith('checkpoint.')


# Every step of write_checkpoint(), in order.
CRASH_POINTS = {
    'log about to be rotated': lambda mp, m: crash_when(
        mp, os, 'rename', before=is_segment),
    'log rotated, no new log yet': lambda mp, m: crash_when(
        mp, os, 'rename', after=is_segment),
    'log rotated, checkpoint not started': lambda mp, m: crash_when(
        mp, m.checkpoints, 'write', before=lambda *a: True),
    'checkpoint written, not renamed into place': lambda mp, m: crash_when(
        mp, os, 'rename', before=is_checkpoint),
    'checkpoint in place, old log not deleted': lambda mp, m: crash_when(
        mp, os, 'remove', before=is_segment),
    'old log deleted': lambda mp, m: crash_when(
        mp, os, 'remove', after=is_segment),
}


def create(m, name):
    r = M.MasterServiceServicer(m).CreateFile(pb.CreateFileRequest(filename=name), None)
    assert r.success, r.message


def namespace(m):
    return ({n: (f.size, list(f.chunks)) for n, f in m.files.items()},
            set(m.directories), {h: (c.version, c.size) for h, c in m.chunks.items()})


def history(m):
    """Records after a checkpoint that give a wrong answer if they are applied
    twice: /a is moved to /b and then recreated, so a second replay moves the
    *new*, empty /a over /b."""
    create(m, '/a')
    m.chunks['chunk_1'] = M.ChunkMetadata('chunk_1', 1, set())
    m.files['/a'].chunks.append('chunk_1')
    m.commit(M.OP_ALLOCATE_CHUNK, filename='/a', chunk_index=0,
             chunk_handle='chunk_1', chunk_version=1)
    update_chunk_size(m, 'chunk_1', 100)
    m.write_checkpoint()
    ok, message = m.move_path('/a', '/b')
    assert ok, message
    create(m, '/a')


@pytest.mark.parametrize('point', CRASH_POINTS)
def test_nothing_is_lost_or_replayed_twice_wherever_a_checkpoint_crashes(
        leader, tmp_path, monkeypatch, point):
    history(leader)
    m = leader
    for attempt in range(2):        # the second crash meets the first's leftovers
        expected = namespace(m)
        with monkeypatch.context() as mp:
            CRASH_POINTS[point](mp, m)
            with pytest.raises(Crash):
                m.write_checkpoint()
        m = make_master(tmp_path)
        assert namespace(m) == expected
        m.state = M.MasterState.LEADER
        create(m, f'/later{attempt}')

    expected = namespace(m)
    m.write_checkpoint()
    m.oplog.close()
    assert namespace(make_master(tmp_path)) == expected


def test_an_operation_committed_while_a_checkpoint_is_written_survives(
        leader, tmp_path, monkeypatch):
    """The checkpoint is written outside metadata_lock so that it does not
    stall clients. Whatever they commit meanwhile is in neither the snapshot
    nor, once the old log is dropped, anywhere else -- unless it went to a
    new log."""
    create(leader, '/before')
    real = leader.checkpoints.write

    def slow_write(number, snap):
        t = threading.Thread(target=create, args=(leader, '/during'))
        t.start()
        t.join(5)
        assert not t.is_alive(), 'a client write was blocked by the checkpoint'
        return real(number, snap)

    monkeypatch.setattr(leader.checkpoints, 'write', slow_write)
    assert leader.write_checkpoint()
    leader.oplog.close()

    assert set(make_master(tmp_path).files) == {'/before', '/during'}


def test_a_failed_checkpoint_loses_nothing(leader, tmp_path, monkeypatch):
    """Disk full, say. The sealed log is then the only copy of its records,
    and the next successful checkpoint has to cover it."""
    create(leader, '/one')
    with monkeypatch.context() as mp:
        def full(*a):
            raise OSError('no space left on device')
        mp.setattr(leader.checkpoints, 'write', full)
        with pytest.raises(OSError):
            leader.write_checkpoint()
    create(leader, '/two')
    assert set(make_master(tmp_path).files) == {'/one', '/two'}

    leader.write_checkpoint()
    leader.oplog.close()
    assert set(make_master(tmp_path).files) == {'/one', '/two'}
    assert not leader.oplog.sealed_segments()


def test_a_sync_does_not_hold_metadata_lock_while_waiting_to_checkpoint(tmp_path):
    """write_checkpoint() takes _checkpoint_lock, then metadata_lock. A sync
    that asked for _checkpoint_lock with metadata_lock in hand would deadlock
    with a checkpoint still running from this node's time as leader."""
    m = make_master(tmp_path, peers=['127.0.0.1:1', '127.0.0.1:2'])
    m.current_term, m.leader_id = 1, 'm1'
    election = M.MasterElectionServiceServicer(m)
    request = pb.SyncMetadataRequest(master_id='m1', term=1, version=50,
                                     metadata_json='{"files": {}}')
    with m._checkpoint_lock:        # what a running checkpoint holds
        t = threading.Thread(target=election.SyncMetadata, args=(request, None),
                             daemon=True)
        t.start()
        t.join(1)
        assert m.metadata_version == 50, 'sync was not applied'
        free = m.metadata_lock.acquire(timeout=2)
        if free:
            m.metadata_lock.release()
    t.join(5)
    assert free, 'metadata_lock held while waiting for _checkpoint_lock'


def test_a_new_leader_keeps_its_heartbeats_going_but_waits_to_serve(tmp_path, monkeypatch):
    """Catching up asks every peer, and a frozen one takes 2 s not to answer.

    Holding state_lock that long stopped the new leader's own heartbeats, so
    the other master called an election, won, and did the same: leadership
    went back and forth for as long as the old leader stayed frozen. Serving
    clients, on the other hand, does have to wait: what they write now would
    be overwritten by the newer state being fetched.
    """
    m = make_master(tmp_path, peers=['127.0.0.1:1', '127.0.0.1:2'])
    m.state, m.current_term = M.MasterState.CANDIDATE, 5
    m.votes_received = {m.master_id}
    probing, answer = threading.Event(), threading.Event()
    monkeypatch.setattr(m, 'catch_up_from_peers',
                        lambda: (probing.set(), answer.wait(10)))

    class Voter:
        def RequestVote(self, request, timeout):
            return pb.ElectionResponse(vote_granted=True, term=5)

        def SendHeartbeat(self, request, timeout):
            return pb.MasterHeartbeatResponse(success=True, term=5)
    monkeypatch.setattr(m, 'connect_to_peer', lambda peer_id: Voter())

    peer = next(iter(m.peers))
    t = threading.Thread(target=m._request_vote_from_peer, args=(peer,), daemon=True)
    t.start()
    assert probing.wait(5)
    free = m.state_lock.acquire(timeout=1)
    if free:
        m.state_lock.release()
    served = m.is_leader()
    announced = M.MasterServiceServicer(m).GetPrimaryMaster(
        pb.GetPrimaryMasterRequest(requester_id='client'), None).success
    answer.set()
    t.join(5)

    assert free, 'state_lock held while catching up'
    assert not served, 'served clients before catching up'
    assert not announced, 'sent clients to a leader that turns them away'
    assert m.is_leader()
