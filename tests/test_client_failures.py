#!/usr/bin/env python3
"""What the client does when a step in the middle of an operation fails.

Stub objects stand in for the servers so that the failure lands on exactly
the step under test.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import grpc  # noqa: E402

import client as C  # noqa: E402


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
