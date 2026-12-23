# ADR-011 — One mutation order per chunk, and fencing off a replaced primary

**Status:** implemented · **Code:** `chunk_server.py` (`mutating`, `check_mutation`, `check_serial`), `master.py` (`grant_lease`) · **Tests:** `tests/test_chunk_mutations.py`, `tests/test_leases.py`, `tests/test_simulation.py`

## The problem

The primary gave every mutation a serial number and nothing ever looked at it.

- **Appends were lost.** Two concurrent appends both read the chunk's size
  before either had written, got the same offset, and one replaced the other.
  Both were acknowledged.
- **Replicas diverged.** Concurrent overwrites reached the two secondaries in
  whichever order the network delivered them.
- **A replaced primary was obeyed.** A chunk server that received an *older*
  chunk version logged a warning and adopted it.
- **Two primaries could hold the same version.** Versions were bumped in the
  leader's memory only. After a failover or a restart the count continued from
  an old value.

## What the paper does

§3.1: the master grants a lease to one replica, the primary, which "picks a
serial order for all mutations to the chunk. All replicas follow this order
when applying mutations." §4.5: whenever the master grants a new lease it
increases the chunk version number, and the replicas record it.

## Decision

1. **The primary holds a per-chunk lock** from choosing the offset until the
   secondaries have answered. They receive one mutation at a time, so their
   order is the primary's order.
2. **A secondary refuses a forward older than the last one it applied.** The
   primary gives up on a slow secondary after 10 s; that forward may still
   arrive later. Serials start from the clock, so they keep increasing when a
   primary restarts.
3. **Every chunk server refuses a version lower than the newest it has seen,
   and one such refusal fails the whole mutation.** Success needs the primary
   and one of two secondaries, and any two such pairs out of three replicas
   share a server. So once the new primary has completed one mutation, the old
   one cannot complete any.
4. **Every new lease has a higher version than all earlier ones**, whichever
   leader granted them: `max(version + 1, term * 1,000,000)`, logged before
   the client hears of it. A new leader has a higher term, so its versions are
   higher even than those of leases it was never told about.

Right after a failover the old and the new primary can each hold their own
lock and forward to the other. A server waiting for the lock therefore
re-checks the version every 200 ms; the old primary's forward is refused, and
the tie is broken. `test_two_primaries_forwarding_to_each_other_do_not_deadlock`
fails if that takes as long as the RPC timeout.

### Rejected alternatives

- **The new leader waits until every old lease must have expired.** No
  versions to compare, but no existing chunk could be written for a full
  `LEASE_TIMEOUT` (60 s) after each failover, and it relies on clocks.
- **Send mutations in parallel, and let secondaries buffer and reorder by
  serial.** What a fast implementation does. Rejected as much more state to
  explain: gaps, buffering limits, and what to do when a serial never arrives.
- **Require the grant to reach a majority of masters before replying.** The
  right answer in a system with a replicated log. This one has none (ADR-007).

## Consequences

- **Mutations of one chunk no longer overlap.** Concurrent appends to one file
  queue behind each other and behind the slowest secondary. Eight clients
  appending to one file were slower than before in both of two comparisons on
  a laptop; it was too busy at the time for the figures to be worth quoting.
  The old code was faster because it lost records. Different chunks are
  independent. A waiting mutation occupies one of the 64 gRPC threads, so
  more than 64 at once on one server can starve the forwards it is waiting
  for, until the 10 s timeout.
- **A lease grant now costs an fsync** and a metadata push, once per chunk per
  minute of writing.
- **Two servers may still both believe they are primary** for up to a lease
  after a failover. The guarantee is that only one can get a mutation
  acknowledged once the newer one has been used.

### Not solved

- A secondary that missed a mutation (it timed out, but the other one
  acknowledged) stays in the location list and is not repaired. A read may
  reach it. The paper has the client retry until all replicas agree.
- Versions seen by a chunk server are in memory. After a restart it accepts
  any version until the current primary writes to it.
- A chunk being cloned for re-replication is not locked against writes.
