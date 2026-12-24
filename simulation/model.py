#!/usr/bin/env python3
"""Simulated cluster: masters, chunk servers and clients over virtual time.

This models the *protocol* in master.py -- the election state machine, lease
granting, heartbeat-driven placement -- rather than importing the real
classes. The real ones are built around threads, gRPC stubs and
`time.time()`, none of which exist here.

That is a real limitation and worth stating plainly: a bug the simulator
finds is a bug in the protocol as modelled, so the next step is always to
confirm it against the real implementation. What the model does buy is the
ability to run ten thousand fault schedules in the time one real cluster
takes to boot, and to replay any of them exactly.

The replication and erasure-coding planners are **not** modelled -- the real
`ReplicationManager` and `ECManager` are imported and driven directly. They
were written to hold no gRPC objects and no master reference precisely so
this would be possible, which is why those decisions are in their ADRs.

See ADR-007.
"""

import os
import sys
from typing import Dict, List, Optional, Set

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from gfs_config import (  # noqa: E402
    LEADER_LEASE_WINDOW, LEASE_TIMEOUT, LEASE_VERSIONS_PER_TERM,
    REPLICATION_SCAN_INTERVAL)
from simulation.core import Network, Simulator  # noqa: E402


# --------------------------------------------------------------- messages
class Msg:
    __slots__ = ('kind', 'term', 'sender', 'payload')

    def __init__(self, kind, term=0, sender='', payload=None):
        self.kind = kind
        self.term = term
        self.sender = sender
        self.payload = payload or {}

    def __repr__(self):
        return f'<{self.kind} term={self.term} from={self.sender}>'


FOLLOWER, CANDIDATE, LEADER = 'follower', 'candidate', 'leader'


class SimMaster:
    """The election state machine from master.py, over virtual time.

    Timing constants come from gfs_config so the simulation exercises the
    values actually shipped, not a parallel set that could drift.
    """

    def __init__(self, node_id: str, peers: List[str], sim: Simulator,
                 net: Network, election_min: float, election_max: float,
                 heartbeat_interval: float):
        self.id = node_id
        self.peers = list(peers)
        self.sim = sim
        self.net = net
        self.election_min = election_min
        self.election_max = election_max
        self.heartbeat_interval = heartbeat_interval

        self.state = FOLLOWER
        self.term = 0
        self.voted_for: Optional[str] = None
        self.votes: Set[str] = set()
        self.leader_id: Optional[str] = None
        self.last_heard = 0.0
        # When a majority last confirmed this node is still leader. Used to
        # refuse lease grants from a partitioned leader -- see grant_lease.
        self.last_majority_ack = 0.0
        self.recent_acks: Dict[str, float] = {}
        self.election_timeout = self._random_timeout()

        # What a leader tracks
        self.chunk_servers: Dict[str, float] = {}     # id -> last heartbeat
        self.leases: Dict[str, dict] = {}             # chunk -> lease
        # This master's metadata: the confirmed writes, the lease version of
        # each chunk, and the version of the whole.
        self.committed: Set[str] = set()
        self.versions: Dict[str, int] = {}
        self.metadata_version = 0
        self.last_leader_heartbeat = float('-inf')
        self.last_sync = 0.0

        # Populated by SimCluster so that a new leader can read the state of
        # the peers it can reach. In master.py that takes two RPCs.
        self.cluster_peers: Optional[Dict[str, 'SimMaster']] = None

        net.register(node_id, self.on_message)

    def _random_timeout(self) -> float:
        return self.sim.rng.uniform(self.election_min, self.election_max)

    @property
    def running(self) -> bool:
        return self.net.is_running(self.id)

    # ----------------------------------------------------------- timers
    def tick(self):
        if not self.running:
            return
        if self.state == LEADER:
            self.send_heartbeats()
            if self.sim.clock.now - self.last_sync >= REPLICATION_SCAN_INTERVAL:
                self.sync_metadata()
            return
        if self.sim.clock.now - self.last_heard >= self.election_timeout:
            self.start_election()

    def start_election(self):
        self.state = CANDIDATE
        self.term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self.last_heard = self.sim.clock.now
        self.election_timeout = self._random_timeout()
        self.sim.record(f'{self.id} starts election term={self.term}')

        # Mirrors the fix in master.py: a node's own vote can already be a
        # majority, and checking only on vote *arrival* means a single-node
        # cluster campaigns forever.
        if len(self.votes) > (len(self.peers) + 1) // 2:
            self.become_leader()
            return

        for peer in self.peers:
            self.net.send(self.id, peer,
                          Msg('RequestVote', self.term, self.id))

    # Set False to reproduce the pre-fix behaviour the simulator found.
    CATCH_UP_ON_PROMOTION = True

    def become_leader(self):
        if self.state != CANDIDATE:
            return
        self.state = LEADER
        self.leader_id = self.id
        # No lease until a majority has answered a heartbeat, as in master.py.
        self.last_majority_ack = float('-inf')
        self.recent_acks = {}

        if self.CATCH_UP_ON_PROMOTION:
            # Found by the simulator (ADR-007): a master that was down or
            # partitioned while writes were acknowledged could win the next
            # election and serve state missing them. Adopt the newest state
            # among the reachable peers, whole: states are not merged.
            #
            # This narrows the window; it does not close it. A write that no
            # reachable peer has is still gone -- only majority-ack-before-
            # reply fixes that, and that means a real replicated log.
            reachable = [self.cluster_peers[p] for p in self.peers
                         if self.cluster_peers and self.net.reachable(self.id, p)]
            newest = max(reachable, key=lambda m: m.metadata_version, default=self)
            if newest.metadata_version > self.metadata_version:
                self.committed = set(newest.committed)
                self.versions = dict(newest.versions)
                self.metadata_version = newest.metadata_version
                self.sim.record(f'{self.id} caught up from {newest.id}')

        self.sim.record(f'{self.id} BECOMES LEADER term={self.term}')
        self.send_heartbeats()

    def send_heartbeats(self):
        for peer in self.peers:
            self.net.send(self.id, peer,
                          Msg('AppendEntries', self.term, self.id,
                              {'sent': self.sim.clock.now}))

    def commit(self):
        """After a change to the metadata: push all of it to the peers without
        waiting for them, like commit() in master.py."""
        version = self.metadata_version + 1
        if self.TERM_IN_METADATA_VERSION:
            version = max(version, self.term * LEASE_VERSIONS_PER_TERM)
        self.metadata_version = version
        self.sync_metadata()

    def sync_metadata(self):
        self.last_sync = self.sim.clock.now
        for peer in self.peers:
            self.net.send(self.id, peer,
                          Msg('SyncMetadata', self.term, self.id,
                              {'committed': set(self.committed),
                               'versions': dict(self.versions),
                               'version': self.metadata_version}))

    # ---------------------------------------------------------- messages
    def on_message(self, src: str, msg: Msg):
        if not self.running:
            return

        # A leader just heard from counts on this node not to help replace it.
        if (msg.kind == 'RequestVote'
                and self.leader_id not in (None, src, self.id)
                and self.sim.clock.now - self.last_leader_heartbeat < self.election_min):
            return

        # Any message from a higher term means this node is stale.
        if msg.term > self.term:
            self.term = msg.term
            self.state = FOLLOWER
            self.voted_for = None
            self.votes = set()
            self.leader_id = None

        if msg.kind == 'RequestVote':
            self._on_request_vote(src, msg)
        elif msg.kind == 'VoteGranted':
            self._on_vote_granted(src, msg)
        elif msg.kind == 'AppendEntries':
            self._on_append_entries(src, msg)
        elif msg.kind == 'AppendEntriesAck':
            self._on_append_ack(src, msg)
        elif msg.kind == 'SyncMetadata':
            self._on_sync_metadata(src, msg)
        elif msg.kind == 'ChunkHeartbeat':
            self._on_chunk_heartbeat(src, msg)

    def _on_request_vote(self, src, msg):
        grant = (msg.term >= self.term
                 and self.voted_for in (None, src))
        if grant:
            self.voted_for = src
            self.last_heard = self.sim.clock.now
            self.net.send(self.id, src, Msg('VoteGranted', self.term, self.id))

    def _on_vote_granted(self, src, msg):
        if self.state != CANDIDATE or msg.term != self.term:
            return
        self.votes.add(src)
        if len(self.votes) > (len(self.peers) + 1) // 2:
            self.become_leader()

    def _on_append_entries(self, src, msg):
        if msg.term >= self.term:
            self.term = msg.term
            self.state = FOLLOWER
            self.leader_id = src
            self.last_heard = self.sim.clock.now
            self.last_leader_heartbeat = self.sim.clock.now
            self.net.send(self.id, src,
                          Msg('AppendEntriesAck', self.term, self.id,
                              {'sent': msg.payload['sent']}))

    def _on_sync_metadata(self, src, msg):
        if (msg.term == self.term and src == self.leader_id
                and msg.payload['version'] >= self.metadata_version):
            self.committed = set(msg.payload['committed'])
            self.versions = dict(msg.payload['versions'])
            self.metadata_version = msg.payload['version']

    def _on_append_ack(self, src, msg):
        if self.state != LEADER or msg.term != self.term:
            return
        # Counted from when the heartbeat was sent.
        self.recent_acks[src] = max(msg.payload['sent'], self.recent_acks.get(src, 0))
        needed = (len(self.peers) + 1) // 2      # with this node: a majority
        acks = sorted(self.recent_acks.values(), reverse=True)
        if len(acks) >= needed:
            self.last_majority_ack = max(self.last_majority_ack, acks[needed - 1])

    def _on_chunk_heartbeat(self, src, msg):
        self.chunk_servers[src] = self.sim.clock.now

    # ------------------------------------------------------------ leases
    # Two rules together keep replicas from diverging. ADR-007 and ADR-011.
    #
    # 1. A leader grants only while it has had majority contact within
    #    LEADER_LEASE_WINDOW, which is shorter than the minimum election
    #    timeout, so it stops before a replacement can be elected.
    # 2. A lease carries a version that starts from the term, so a new
    #    leader's leases outrank those of its predecessor, including ones it
    #    was never told about. Chunk servers refuse the lower version.
    #
    # The flags exist so that a run can show what happens without a rule.
    ENFORCE_LEADER_LEASE = True
    TERM_IN_LEASE_VERSION = True
    # Without it, a deposed leader that logged more operations alone looks
    # newer than its successor.
    TERM_IN_METADATA_VERSION = True

    def grant_lease(self, chunk: str, holder: str) -> bool:
        """Name a primary for a chunk, or confirm the one it has."""
        if self.state != LEADER or not self.running:
            return False
        now = self.sim.clock.now

        # A partitioned leader does not know it has been deposed: nothing
        # reaches it to say so.
        if self.ENFORCE_LEADER_LEASE:
            if now - self.last_majority_ack > LEADER_LEASE_WINDOW:
                self.sim.record(
                    f'{self.id} REFUSES lease on {chunk}: no majority contact '
                    f'for {now - self.last_majority_ack:.3f}s')
                return False
        existing = self.leases.get(chunk)
        if existing and existing['expires'] > now:
            return True          # the client is sent to the current primary

        version = self.versions.get(chunk, 1) + 1
        if self.TERM_IN_LEASE_VERSION:
            version = max(version, self.term * LEASE_VERSIONS_PER_TERM)
        self.versions[chunk] = version
        self.commit()
        self.leases[chunk] = {'holder': holder, 'term': self.term,
                              'expires': now + LEASE_TIMEOUT, 'version': version}
        self.sim.leases_granted.append((chunk, holder, version, now))
        self.sim.record(f'{self.id} grants lease on {chunk} to {holder}, '
                        f'version {version}')
        return True

    def active_leases(self) -> Dict[str, dict]:
        now = self.sim.clock.now
        return {c: l for c, l in self.leases.items() if l['expires'] > now}

    def crash(self):
        """Lose all volatile state, keep what the oplog would have kept.

        `committed` survives because ADR-001 makes it durable before the
        client is told yes; leases and election state do not, which is the
        whole point of the lease expiry mechanism.
        """
        self.state = FOLLOWER
        self.votes = set()
        self.leader_id = None
        self.leases = {}
        self.chunk_servers = {}
        self.last_heard = self.sim.clock.now
        self.election_timeout = self._random_timeout()


class SimChunkServer:
    def __init__(self, node_id: str, masters: List[str], sim: Simulator,
                 net: Network, heartbeat_interval: float):
        self.id = node_id
        self.masters = list(masters)
        self.sim = sim
        self.net = net
        self.heartbeat_interval = heartbeat_interval
        self.chunks: Set[str] = set()
        net.register(node_id, self.on_message)

    @property
    def running(self) -> bool:
        return self.net.is_running(self.id)

    def tick(self):
        if not self.running:
            return
        for m in self.masters:
            self.net.send(self.id, m,
                          Msg('ChunkHeartbeat', 0, self.id,
                              {'chunks': set(self.chunks)}))

    def on_message(self, src: str, msg: Msg):
        pass


class SimCluster:
    """A whole simulated cluster, wired up and ready to run."""

    def __init__(self, seed: int, n_masters: int = 3, n_chunkservers: int = 4,
                 drop_rate: float = 0.0, min_latency: float = 0.001,
                 max_latency: float = 0.010):
        from gfs_config import (ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX,
                                MASTER_HEARTBEAT_INTERVAL, HEARTBEAT_INTERVAL)

        self.sim = Simulator(seed)
        # Every grant by any master, in order: (chunk, holder, version, time).
        self.sim.leases_granted = []
        self.net = Network(self.sim, min_latency=min_latency,
                           max_latency=max_latency, drop_rate=drop_rate)

        master_ids = [f'm{i}' for i in range(n_masters)]
        self.masters: Dict[str, SimMaster] = {}
        for mid in master_ids:
            peers = [p for p in master_ids if p != mid]
            self.masters[mid] = SimMaster(
                mid, peers, self.sim, self.net,
                election_min=ELECTION_TIMEOUT_MIN / 1000.0,
                election_max=ELECTION_TIMEOUT_MAX / 1000.0,
                heartbeat_interval=MASTER_HEARTBEAT_INTERVAL / 1000.0)

        self.chunkservers: Dict[str, SimChunkServer] = {}
        for i in range(n_chunkservers):
            cid = f'cs{i}'
            self.chunkservers[cid] = SimChunkServer(
                cid, master_ids, self.sim, self.net,
                heartbeat_interval=HEARTBEAT_INTERVAL)

        for m in self.masters.values():
            m.cluster_peers = self.masters

        # Timers. Jitter on the master tick is what prevents every node from
        # timing out in lockstep and splitting the vote forever.
        for m in self.masters.values():
            self.sim.every(m.heartbeat_interval, m.tick, f'tick-{m.id}',
                           jitter=m.heartbeat_interval * 0.1)
        for c in self.chunkservers.values():
            self.sim.every(c.heartbeat_interval, c.tick, f'tick-{c.id}',
                           jitter=c.heartbeat_interval * 0.1)

    # ------------------------------------------------------------ queries
    def leaders(self) -> List[SimMaster]:
        return [m for m in self.masters.values()
                if m.state == LEADER and m.running]

    def leaders_in_term(self, term: int) -> List[SimMaster]:
        return [m for m in self.masters.values() if m.state == LEADER
                and m.term == term]

    def run(self, duration: float, on_step=None):
        return self.sim.run_until(self.sim.clock.now + duration, on_step)
