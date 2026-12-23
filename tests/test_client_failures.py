#!/usr/bin/env python3
"""What the client does when a step in the middle of an operation fails.

Stub objects stand in for the servers so that the failure lands on exactly
the step under test.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import grpc  # noqa: E402
import pytest  # noqa: E402

import client as C  # noqa: E402
import gfs_pb2 as pb  # noqa: E402


def make_client(monkeypatch):
    monkeypatch.setattr(C.MultiMasterGFSClient, 'discover_leader',
                        lambda self, **kw: True)
    return C.MultiMasterGFSClient(['127.0.0.1:1'])


def test_a_read_falls_back_to_shards_when_every_replica_fails(monkeypatch):
    """Around an EC conversion the master can hand out replicas and shards
    together, and the replicas may be deleted before the read reaches them."""
    client = make_client(monkeypatch)
    replica = [{'server_id': 'cs0', 'address': '127.0.0.1', 'port': 1}]

    def locations(handle):
        client._ec_info[handle] = {'k': 1, 'm': 1, 'original_length': 5, 'shards': []}
        return replica

    monkeypatch.setattr(client, 'get_chunk_locations', locations)
    monkeypatch.setattr(client, 'get_chunk_server_stub', lambda a, p: None)
    monkeypatch.setattr(client, '_read_chunk_ec', lambda h, o, n: b'shard')

    assert client.read_chunk('chunk_x', 0, 5) == b'shard'


# ------------------------------------------------------- the size update
class Reply:
    def __init__(self, **fields):
        self.__dict__.update({'success': True, 'message': '', **fields})


class FakeServers:
    """Master and chunk server in one: everything succeeds except the size
    update, which answers whatever `size_replies` says, in order. Optional
    `lease_replies` come before the lease is granted."""

    def __init__(self, size_replies, lease_replies=()):
        self.size_replies = list(size_replies)
        self.lease_replies = list(lease_replies)

    def RequestLease(self, request, **kw):
        assert kw.get('timeout'), 'a frozen leader would block the client for ever'
        if self.lease_replies:
            reply = self.lease_replies.pop(0)
            if isinstance(reply, Exception):
                raise reply
            return reply
        loc = pb.ChunkLocation(server_id='cs0', address='127.0.0.1', port=1)
        return Reply(success=True, primary_server='cs0', locations=[loc], chunk_version=1)

    def PushData(self, request, **kw):
        return Reply(pipeline_complete=True)

    def WriteChunk(self, request, **kw):
        return Reply()

    def AppendChunk(self, request, **kw):
        return Reply(offset=0)

    def UpdateChunkSize(self, request, **kw):
        reply = self.size_replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class Unavailable(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


def write_and_append(monkeypatch, size_replies, lease_replies=()):
    results = []
    for operation in ('write', 'append'):
        client = make_client(monkeypatch)
        client.current_leader = 'leader'
        servers = FakeServers(size_replies, lease_replies)
        monkeypatch.setattr(client, 'get_master_stub', lambda a, s=servers: s)
        monkeypatch.setattr(client, 'get_chunk_server_stub', lambda a, p, s=servers: s)
        monkeypatch.setattr(client, 'discover_leader', lambda c=client, **kw: (
            setattr(c, 'current_leader', 'leader') or True))
        if operation == 'write':
            results.append(client._write_chunk_with_lease('chunk_x', 0, b'data', []))
        else:
            results.append(client._record_append_with_lease('chunk_x', b'data', [], '/f', 0) >= 0)
    return results


def test_a_write_whose_size_update_is_refused_is_not_reported_as_success(monkeypatch):
    """Readers stop at the size the master knows. Data it was never told
    about is unreadable, so 'success' would be a lie."""
    refused = [Reply(success=False, message='Chunk chunk_x not found')] * 9
    assert write_and_append(monkeypatch, refused) == [False, False]


def test_the_size_update_is_retried_on_the_next_leader(monkeypatch):
    """The leader dying between the data write and the size update is a
    failover, not a reason to fail the write."""
    replies = [Unavailable(),
               Reply(success=False, message='Not the leader master, please retry with the leader'),
               Reply()]
    assert write_and_append(monkeypatch, replies) == [True, True]


class TimedOut(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


@pytest.mark.parametrize('failure', [
    Unavailable(), TimedOut(),
    Reply(success=False, message='Not the leader master, please retry with the leader')])
def test_a_lease_request_looks_for_the_new_leader(monkeypatch, failure):
    """It used to ask the leader it knew three times and give up, or wait for
    ever if that leader was frozen."""
    searches = []
    real = C.MultiMasterGFSClient._execute_with_leader_failover

    def spy(self, *args):
        self.discover_leader = lambda **kw: (
            searches.append(1), setattr(self, 'current_leader', 'leader')) and True
        return real(self, *args)
    monkeypatch.setattr(C.MultiMasterGFSClient, '_execute_with_leader_failover', spy)

    assert write_and_append(monkeypatch, [Reply()], [failure]) == [True, True]
    assert len(searches) == 2       # one for the write, one for the append


@pytest.mark.parametrize('failure', [
    Unavailable(), TimedOut(),
    pb.CreateFileResponse(success=False,
                          message='Not the leader master, please retry with the leader')])
def test_every_metadata_call_looks_for_the_new_leader(monkeypatch, failure):
    """A client that had talked to a leader which froze or was replaced kept
    asking it, and every create failed from then on."""
    class Master:
        def CreateFile(self, request, timeout):
            if isinstance(failure, Exception):
                raise failure
            return failure

    class NewMaster:
        def CreateFile(self, request, timeout):
            return pb.CreateFileResponse(success=True)

    client = make_client(monkeypatch)
    client.current_leader = 'old'
    monkeypatch.setattr(client, 'get_master_stub',
                        lambda a: {'old': Master(), 'new': NewMaster()}[a])
    monkeypatch.setattr(client, 'discover_leader',
                        lambda **kw: setattr(client, 'current_leader', 'new') or True)
    assert client.create_file('/f')
    assert client.current_leader == 'new'
