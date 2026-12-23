# ADR-011 — One mutation order per chunk, and fencing off replaced primaries and stale replicas

**Status:** implemented · **Code:** `chunk_server.py` (`mutating`, `check_mutation`, `check_serial`, `read_for_clone`), `master.py` (`grant_lease`, `note_replica`) · **Tests:** `tests/test_chunk_mutations.py`, `tests/test_leases.py`, `tests/test_simulation.py`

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
- **A replica that missed a mutation could destroy it.** The primary and one
  secondary were enough to confirm. The other secondary could be the next
  primary, append at its own shorter length, and overwrite the confirmed
  record on every replica. Right after a failover, when only one server had
  reported to the new leader, that one server confirmed writes alone.

## What the paper does

§3.1: the master grants a lease to one replica, the primary, which "picks a
serial order for all mutations to the chunk. All replicas follow this order
when applying mutations." §4.5: whenever the master grants a new lease it
increases the chunk version number, and the replicas record it. The primary
replies with success only if every secondary did. A replica with an older
version than the master's is stale: it is never used and is garbage collected.

## Decision

1. **The primary holds a per-chunk lock** from choosing the offset until the
   secondaries have answered. They receive one mutation at a time, so their
   order is the primary's order.
2. **A secondary refuses a forward older than the last one it applied.** The
   primary gives up on a slow secondary after 10 s; that forward may still
   arrive later. Serials start from the clock, so they keep increasing when a
   primary restarts.
3. **Every chunk server refuses a version lower than the newest it has seen,
   and one such refusal fails the whole mutation.** A lease needs at least two
   of the three replicas, and every replica in it has to confirm. Any two such
   sets share a server. So once the new primary has completed one mutation,
   the old one cannot complete any.
4. **Every new lease has a higher version than all earlier ones**, whichever
   leader granted them: `max(version + 1, term * 1,000,000)`, logged before
   the client hears of it. A new leader has a higher term, so its versions are
   higher even than those of leases it was never told about.
5. **A lease is for a fixed set of replicas.** When a server dies, or the
   client reports that a mutation failed, the next request gets a new version
   and the replicas that are left.
6. **A replica that was left out is recognised by its version.** Chunk servers
   keep it on disk and report it in every heartbeat. The master lists only
   replicas that are at the version of the newest lease it granted. A new
   leader has granted none yet, so it goes by the highest version reported.
   Stale replicas are deleted once three good ones exist, not before.
7. **Copying a replica fences its source.** From the moment it is read, it
   refuses mutations under the current lease. One that arrived later would be
   on every replica its client knows, and missing from the copy. The client's
   retry gets a new lease that includes the copy.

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

- **Confirm with a majority and repair the rest later.** Writes would continue
  without a pause when one replica is slow. It needs a record of which replica
  missed what; the version only says that it missed something.

## Consequences

- **A write waits when a replica dies**, until the master drops that server
  (two missed heartbeats, 10 s) and leaves it out of the next lease. That was
  already so, because the data is pushed to every replica first.
- **A failed append may have been applied on some replicas.** The client
  retries, so a record can appear twice, and replicas can differ in regions
  that were never confirmed. This is the paper's at-least-once append.
- **A file that is appended to without a pause can delay its own repair.** If
  the client gets its new lease before the copy has been reported, the copy is
  already stale and is made again.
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

- The grant is not replicated before the client uses it. If the leader dies at
  that moment, while a server with an older replica comes back and the client's
  last write is still on its way, a new leader could accept the older replica.
- If every replica in the newest lease is lost for good and two older ones
  return to a new leader, it serves those, without the later writes.
