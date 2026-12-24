#!/usr/bin/env python3
"""Operation log and checkpoints for master metadata.

The original master persisted by dumping its entire metadata to JSON from a
background loop every 30 seconds, which means a crash loses up to 30 seconds of
acknowledged namespace operations and the cost of one `CreateFile` grows with
the size of the whole namespace.

This is the GFS paper's answer instead (§2.6.3): an append-only operation log
that is flushed and fsync'd *before* the master replies to a client, plus
periodic checkpoints so replay stays bounded. Recovery is "load newest valid
checkpoint, replay the log tail".

Record framing on disk:

    u32 payload_len | u32 crc32(payload) | payload bytes

The length-and-checksum frame is what makes a torn tail detectable. A crash
mid-write leaves a short read or a bad CRC; recovery truncates there and keeps
everything before it, rather than refusing to start. See ADR-001.
"""

import errno
import json
import os
import struct
import threading
import time
import zlib
from typing import Callable, Dict, Iterator, List, Optional, Tuple

_HEADER = struct.Struct('<II')      # payload_len, crc32
_HEADER_SIZE = _HEADER.size


# --------------------------------------------------------------------------
# Record types
# --------------------------------------------------------------------------
# Only namespace and chunk-identity facts are logged. Replica *locations* are
# deliberately NOT logged: the paper rebuilds them from chunk server heartbeats
# at startup, because the chunk servers are the authority on what they actually
# hold and a logged location is a lie the moment a disk dies. See ADR-001.

OP_CREATE_FILE = 'create_file'
OP_DELETE_FILE = 'delete_file'
OP_CREATE_DIR = 'create_dir'
OP_DELETE_DIR = 'delete_dir'
OP_MOVE = 'move'
OP_ALLOCATE_CHUNK = 'allocate_chunk'
OP_UPDATE_CHUNK_SIZE = 'update_chunk_size'
OP_UPDATE_FILE_SIZE = 'update_file_size'
OP_BUMP_CHUNK_VERSION = 'bump_chunk_version'
OP_RETIRE_REPLICAS = 'retire_replicas'

ALL_OPS = {
    OP_CREATE_FILE, OP_DELETE_FILE, OP_CREATE_DIR, OP_DELETE_DIR, OP_MOVE,
    OP_ALLOCATE_CHUNK, OP_UPDATE_CHUNK_SIZE, OP_UPDATE_FILE_SIZE,
    OP_BUMP_CHUNK_VERSION, OP_RETIRE_REPLICAS,
}


class CorruptRecord(Exception):
    pass


def fsync_dir(path: str):
    """Make a rename or create inside `path` survive a crash."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# --------------------------------------------------------------------------
# Append-only log
# --------------------------------------------------------------------------
class OperationLog:
    """Append-only, fsync-on-commit, with group commit.

    Group commit matters more than it looks. An fsync on this machine costs
    on the order of a millisecond, so one fsync per mutation caps the master at
    roughly a thousand namespace ops/sec *regardless* of how many threads are
    calling. Batching concurrent appends into a single fsync lifts that ceiling
    by about the batch size, at the cost of up to `group_commit_ms` of extra
    latency on an otherwise-idle master. See ADR-002.
    """

    def __init__(self, path: str, group_commit_ms: float = 5.0,
                 logger=None):
        self.path = path
        self.group_commit_s = max(0.0, group_commit_ms / 1000.0)
        self.logger = logger

        os.makedirs(os.path.dirname(os.path.abspath(path)) or '.', exist_ok=True)
        self._f = open(path, 'ab', buffering=0)

        self._lock = threading.Lock()
        self._durable_seq = 0      # records fsync'd
        self._queued_seq = 0       # records written to the file object
        self._commit_cv = threading.Condition(self._lock)
        self._committing = False
        self._failed = False       # an fsync failed; nothing more is accepted

        self.records_since_checkpoint = self._count_records()

        # Observability: these go straight into the benchmark output.
        self.stats = {'appends': 0, 'fsyncs': 0, 'bytes': 0}

    # ------------------------------------------------------------- writing
    def append(self, op: str, **fields) -> int:
        """Write one record and do not return until it is on disk.

        Returns the record's sequence number. Callers must not reply to a
        client before this returns -- that ordering *is* the durability
        guarantee.
        """
        if op not in ALL_OPS:
            raise ValueError(f'unknown op {op!r}')
        payload = json.dumps({'op': op, 'ts': time.time(), **fields},
                             separators=(',', ':')).encode()
        frame = _HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload

        with self._lock:
            self._write(frame)
            self._queued_seq += 1
            seq = self._queued_seq
            self.records_since_checkpoint += 1
            self.stats['appends'] += 1
            self.stats['bytes'] += len(frame)
            self._await_durable(seq)
        return seq

    def _write(self, frame: bytes):
        """Write a whole frame or none of it. A full disk can take part of
        one, and whatever is logged after that would be unreadable."""
        if self._failed:
            raise OSError('operation log failed earlier; restart to recover')
        end = os.fstat(self._f.fileno()).st_size
        try:
            written = self._f.write(frame)
            if written != len(frame):
                raise OSError(errno.ENOSPC, f'short write: {written} of {len(frame)} bytes')
        except OSError:
            self._f.truncate(end)
            raise

    def _await_durable(self, seq: int):
        """Called with the lock held. Either performs the group's fsync or
        waits for whoever is already doing one to cover this record."""
        while self._durable_seq < seq:
            if self._failed:
                raise OSError('operation log could not be flushed')
            if self._committing:
                # Someone else is mid-fsync. Their flush may or may not cover
                # us depending on when we wrote, so just wait and re-check.
                self._commit_cv.wait(timeout=1.0)
                continue

            self._committing = True
            if self.group_commit_s:
                # wait() releases the lock, and has to: that is how writers
                # arriving in this window get to append their records. They
                # see _committing and wait. We take the lock again before
                # reading _queued_seq, so the fsync below covers them all.
                self._commit_cv.wait(timeout=self.group_commit_s)

            batch_through = self._queued_seq
            try:
                self._f.flush()
                os.fsync(self._f.fileno())
                self._durable_seq = batch_through
                self.stats['fsyncs'] += 1
            except OSError:
                # What reached the disk is unknown now, and a second fsync
                # may claim success without writing it.
                self._failed = True
                raise
            finally:
                self._committing = False
                self._commit_cv.notify_all()

    # ------------------------------------------------------------- reading
    def _count_records(self) -> int:
        return sum(1 for _ in self.replay(tolerate_tail=True))

    def replay(self, tolerate_tail: bool = True,
               path: Optional[str] = None) -> Iterator[dict]:
        """Yield every intact record in order, from oplog.bin or from the
        sealed segment at `path`.

        A short read or bad CRC at the end is a crash that happened mid-append;
        that is expected, and we stop there. The same damage in the *middle* of
        the file is real corruption and raises.
        """
        path = path or self.path
        if not os.path.exists(path):
            return
        size = os.path.getsize(path)
        with open(path, 'rb') as f:
            while True:
                offset = f.tell()
                header = f.read(_HEADER_SIZE)
                if len(header) < _HEADER_SIZE:
                    if header and not tolerate_tail:
                        raise CorruptRecord(f'short header at {offset}')
                    return
                length, crc = _HEADER.unpack(header)
                payload = f.read(length)
                if len(payload) < length:
                    if not tolerate_tail:
                        raise CorruptRecord(f'short payload at {offset}')
                    return
                if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                    at_tail = f.tell() >= size
                    if at_tail and tolerate_tail:
                        return
                    raise CorruptRecord(f'crc mismatch at offset {offset}')
                try:
                    yield json.loads(payload)
                except json.JSONDecodeError as e:
                    raise CorruptRecord(f'bad json at {offset}: {e}')

    def truncate_tail(self) -> int:
        """Cut the file back to the last intact record.

        Run once at startup. Without it the next append lands after a torn
        frame, and every later replay stops at that point -- silently losing
        everything written afterwards.
        """
        good_end = 0
        try:
            with open(self.path, 'rb') as f:
                while True:
                    header = f.read(_HEADER_SIZE)
                    if len(header) < _HEADER_SIZE:
                        break
                    length, crc = _HEADER.unpack(header)
                    payload = f.read(length)
                    if len(payload) < length:
                        break
                    if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                        break
                    good_end = f.tell()
        except FileNotFoundError:
            return 0

        actual = os.path.getsize(self.path)
        if good_end < actual:
            with self._lock:
                self._f.close()
                with open(self.path, 'r+b') as f:
                    f.truncate(good_end)
                    f.flush()
                    os.fsync(f.fileno())
                self._f = open(self.path, 'ab', buffering=0)
            if self.logger:
                self.logger.warning(
                    f'oplog: discarded {actual - good_end} bytes of torn tail '
                    f'(crash during append)')
        return actual - good_end

    # -------------------------------------------------------------- rotate
    # A checkpoint takes the log over in two steps, so that it can be written
    # without stopping the clients:
    #
    #   rotate(n)          under the master's lock, together with the snapshot:
    #                      oplog.bin -> oplog.<n>.bin, new empty oplog.bin
    #   (checkpoint n is written and fsync'd, no lock held)
    #   drop_segments(n)   only now is the sealed log redundant
    #
    # Recovery replays whatever sealed segments are left, then oplog.bin.

    def _segment_path(self, number: int) -> str:
        stem, ext = os.path.splitext(self.path)
        return f'{stem}.{number:012d}{ext}'

    def sealed_segments(self) -> List[Tuple[int, str]]:
        """Logs sealed by rotate() whose checkpoint never completed, oldest first."""
        directory = os.path.dirname(os.path.abspath(self.path))
        stem, ext = os.path.splitext(os.path.basename(self.path))
        out = []
        for name in os.listdir(directory):
            number = name[len(stem) + 1:-len(ext)]
            if name.startswith(stem + '.') and name.endswith(ext) and number.isdigit():
                out.append((int(number), os.path.join(directory, name)))
        return sorted(out)

    def rotate(self, number: int):
        """Seal the log so far as segment `number` and continue in a new one."""
        with self._lock:
            if self.records_since_checkpoint == 0:
                return
            self._f.flush()
            os.fsync(self._f.fileno())
            self._f.close()
            os.rename(self.path, self._segment_path(number))
            self._f = open(self.path, 'ab', buffering=0)
            fsync_dir(os.path.dirname(os.path.abspath(self.path)))
            self._durable_seq = self._queued_seq     # all fsync'd just above
            self._commit_cv.notify_all()
            self.records_since_checkpoint = 0

    def drop_segments(self, through: int):
        """Delete sealed logs up to `through`. Only safe once a checkpoint
        numbered `through` or higher is durable."""
        for number, path in self.sealed_segments():
            if number <= through:
                os.remove(path)

    def close(self):
        with self._lock:
            try:
                self._f.flush()
                os.fsync(self._f.fileno())
            except (OSError, ValueError):
                pass
            try:
                self._f.close()
            except (OSError, ValueError):
                pass


# --------------------------------------------------------------------------
# Checkpoints
# --------------------------------------------------------------------------
class CheckpointStore:
    """Numbered checkpoints written atomically.

    Write to a temp file in the same directory, fsync it, then `os.rename` over
    the target. Rename is atomic within a filesystem, so a reader either sees
    the whole old checkpoint or the whole new one -- never a half-written file.
    The directory itself is fsync'd afterwards, otherwise the rename can still
    be lost on a crash even though the file contents are safe.
    """

    PREFIX = 'checkpoint.'
    SUFFIX = '.json'

    def __init__(self, directory: str, keep: int = 2, logger=None):
        self.dir = directory
        self.keep = max(1, keep)
        self.logger = logger
        os.makedirs(directory, exist_ok=True)

    def _path(self, number: int) -> str:
        return os.path.join(self.dir, f'{self.PREFIX}{number:012d}{self.SUFFIX}')

    def list_checkpoints(self) -> List[Tuple[int, str]]:
        out = []
        for name in os.listdir(self.dir):
            if name.startswith(self.PREFIX) and name.endswith(self.SUFFIX):
                stem = name[len(self.PREFIX):-len(self.SUFFIX)]
                try:
                    out.append((int(stem), os.path.join(self.dir, name)))
                except ValueError:
                    continue
        return sorted(out)

    def latest(self) -> Optional[Tuple[int, dict]]:
        """Newest checkpoint that parses. Walk backwards so a corrupt newest
        checkpoint falls back to the previous one instead of losing the
        namespace -- which is the reason we keep more than one."""
        for number, path in reversed(self.list_checkpoints()):
            try:
                with open(path, 'rb') as f:
                    raw = f.read()
                if len(raw) < 4:
                    raise CorruptRecord('too short')
                stored_crc = struct.unpack('<I', raw[:4])[0]
                body = raw[4:]
                if (zlib.crc32(body) & 0xFFFFFFFF) != stored_crc:
                    raise CorruptRecord('crc mismatch')
                return number, json.loads(body)
            except (OSError, ValueError, CorruptRecord) as e:
                if self.logger:
                    self.logger.error(f'checkpoint {path} unusable ({e}), trying older')
                continue
        return None

    def write(self, number: int, payload: dict) -> str:
        body = json.dumps(payload, separators=(',', ':')).encode()
        blob = struct.pack('<I', zlib.crc32(body) & 0xFFFFFFFF) + body

        final = self._path(number)
        tmp = final + '.tmp'
        with open(tmp, 'wb') as f:
            f.write(blob)
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, final)

        # Without this the rename itself can be lost on power failure.
        fsync_dir(self.dir)

        self._prune()
        return final

    def _prune(self):
        existing = self.list_checkpoints()
        for _, path in existing[:-self.keep]:
            try:
                os.remove(path)
            except OSError:
                pass
