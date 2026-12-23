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
