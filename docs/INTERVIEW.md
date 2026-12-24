# Interview drill sheet

The questions this project actually invites, with answers you should be able
to give without notes. If you can't answer one from memory, that section of
the code isn't yours yet — go read it and the matching ADR.

**The single most important skill here:** being able to draw the write path
on a whiteboard and name what breaks at each step. Everything else follows.

---

## 1. "Walk me through what happens when I write 1 GB."

1. Client splits it into **16 chunks of 64 MB** (`CHUNK_SIZE`).
2. For each chunk, client asks the master to `AllocateChunk`. Master picks
   **3 chunk servers** ordered by free space, creates chunk metadata, and —
   critically — **appends an operation-log record and fsyncs it before
   replying**. Returns the handle and the three locations.
3. Client asks for a **lease**. Master picks one replica as **primary**,
   raises the chunk's **version number**, logs it, and grants for 60 s. The
   newest version marks the current primary; chunk servers refuse older ones.
4. Client **pushes the data along a chain** — client → nearest replica →
   next → next — not to all three in parallel. Data flow is decoupled from
   control flow so each machine's outbound bandwidth is used once.
   (`PushData`, GFS §3.1.)
5. Once all three have the bytes buffered, client sends a **write request to
   the primary only**. Primary takes the chunk's lock, assigns a serial
   number, applies locally, forwards to the secondaries, waits for them, and
   only then releases the lock. That lock is what makes the order the same
   everywhere ([ADR-011](adr/011-mutation-order-and-fencing.md)).
6. Primary acks only if every secondary did; client tells
   the master the new size, which is another fsync'd log record. If that call
   fails, the write fails, because readers stop at the size the master knows.

**Where it breaks:** if a secondary misses step 5, the write is not confirmed.
The client asks again, naming the server that failed, and gets a new lease with
a higher version and without that server. The master logs which servers belong
to each lease, and trusts only those and copies made of them. So the server is
not listed again until it has been re-copied, even by a new leader.
It used to be enough if one of two secondaries confirmed. Then the one that had
missed the write could become primary and overwrite it everywhere.

---

## 2. "The leader dies mid-write. What does the client see?"

- **Data** already acknowledged is on every replica in the lease, at least two.
- **Metadata** already acknowledged was fsync'd to the leader's log, so it
  survives if that leader restarts ([ADR-001](adr/001-operation-log.md),
  `test_acknowledged_creates_survive_leader_sigkill`). If another master takes
  over, it usually has it too, but that is not guaranteed. See Q7.
- The in-flight write fails. The client's `_execute_with_leader_failover`
  discovers the new leader and retries.
- Failover cannot be faster than the election timeout (800–1600 ms).
- An append that was retried can appear twice: at-least-once, as in the paper.

---

## 3. "Why isn't your multi-master actually Raft?"

Say this plainly, don't let them find it:

> It isn't. There's leader election with terms, randomized timeouts and
> majority voting — that part is real Raft. But there's **no replicated log
> and no majority ack before replying to a client**. Metadata is synced to
> peers best-effort. So failover can lose acknowledged writes.

Then: *"I quantified it rather than guessing. Under 1,000 harsh fault schedules
my simulator loses an acknowledged write in 401. Catch-up on promotion cuts that
to 157, and only a real replicated log closes it."*

This answer is strictly better than claiming consensus and getting caught.

---

## 4. "Explain Reed–Solomon like I don't know it."

> Split the data into **k shards**, compute **m parity shards**, and any
> **k of the k+m** reconstruct the original. I use RS(6,3): 9 shards, any 6
> rebuild it. That's **1.5× storage instead of 3×**, and it survives **3**
> failures where 3× replication dies on its third.

If they push on mechanics:

> Each byte position is independent. The k data bytes are a vector; multiply
> by a **(k+m)×k encoding matrix** to get k+m output bytes. Lose some — cross
> out those rows, leaving a k×k matrix, invert it, multiply. It works because
> the matrix is built so **every k×k submatrix is invertible** (Vandermonde).
> Ordinary arithmetic overflows a byte, so it's all in **GF(2⁸)**: addition is
> XOR, multiplication is done with log/antilog tables.

**"Why systematic form?"** The first k shards are the input verbatim, so a
read that lost nothing is a concatenation with no decode.

**"Why not just use a library?"** For a product I would — `pyeclib`/Jerasure
are faster. I wrote it because the field arithmetic is the interesting part.

---

## 5. "Why EC for warm data and not everything?"

Encoding costs CPU and a degraded read costs **6 network fetches plus a
matrix inversion** instead of one read from one replica. Hot data is read and
written constantly; paying that on every access is a bad trade. So:
replication for hot, background conversion once a chunk has been untouched
for N seconds. **That's SeaweedFS's design** — writes never pay encode cost.

**The ordering rule that matters:** replicas are dropped **only after every
shard is confirmed placed**. Between those points the chunk is stored twice.
Wasteful for a few seconds, and the only ordering where a crashed conversion
can't lose data.

---

## 6. "What's a bug you found, and how?"

Lead with the simulator one — it's the best story.

> A partitioned leader can't know it's been deposed, so it kept granting
> write leases while the majority side elected a replacement doing the same.
> Two primaries on one chunk means two independent mutation orders and
> replicas silently diverge.
>
> I found it with deterministic simulation testing — whole cluster in one
> thread over virtual time, every source of randomness behind one seed, so
> any failure replays exactly. It appeared on seed 165; my shrinker reduced
> 12 injected faults to **2**, and the trace shows 240 ms of overlap.
>
> (That trace is from the first version of the model, which used 0.5 s
> leases.) Fixed with **leader leases**: a leader may only grant if a majority
> confirmed it within 400 ms, and a master that heard its leader within the
> last 800 ms refuses to vote for anyone else. So a partitioned leader stops
> granting before a replacement can exist, and lease versions cover the rest.
>
> The follow-up is as good as the bug: twice the simulator was too kind. It used
> 0.5 s leases where production uses 60 s, so it could not see that a new
> leader reused lease **versions**. With the real constant, about half of all
> fault schedules failed, because versions were not logged either. Fixed by
> logging them and starting them from the term. It also
> copied writes across partitions, so it lost 23 writes where the corrected
> model loses 157.

The one the simulator could not find came from a code review: after a failover,
stale replicas that reported first were trusted, and the good ones deleted.
The model has no replicas. Fixed by logging the members of each lease.

Others, if asked for more: `move_path` crashed on any nested directory
move; `master_lock` was commented out while three call sites used it; the
reconnect path built a protobuf from fields that don't exist; a
single-master cluster could never elect itself.

---

## 7. "What's the failure mode you're least confident about?"

Have a real answer. This question separates people who built something from
people who assembled something.

> Metadata durability across failover. The oplog makes a *single* master
> crash-safe, but the multi-master layer isn't consensus, so a write
> acknowledged by a leader that then dies — with no peer having received it —
> is gone. My simulator still hits that on **157 of 1000 fault schedules**
> after all fixes. I know the shape of the fix (majority ack before reply,
> i.e. a real replicated log); I haven't done it.

Runner-up: **the EC conversion window**. If a chunk server crashes
mid-encode, partial shards are left behind, which is harmless. But if a client
**overwrites the chunk while it is being encoded**, the overwrite can be lost:
nothing compares versions before the replicas are dropped. That is why erasure
coding is off by default. The fix is to record the version at encode time and
abandon the conversion if it changed.

---

## 8. "Your group commit made it slower. Explain."

> Standard WAL optimization: batch concurrent mutations into one fsync. I
> implemented it, measured it, and it was about **3× slower** on my laptop
> (figures in ADR-002).
>
> The reason is specific to my master: `commit()` runs while holding
> `metadata_lock`, so mutations are already serialized. Only one thread is
> ever in the commit path, no second writer arrives during the batching
> window, so no batch ever forms — the wait is pure added latency, capping
> throughput at 1/window.
>
> I turned it off by default and documented why. The real prerequisite is
> narrowing the lock, which is a genuine concurrency change I didn't want to
> make on a hunch.

**Why this answer lands:** it shows measurement beating intuition, and the
discipline to ship the slower-sounding-but-faster configuration.

---

## 9. Numbers

| | |
|---|---|
| Storage overhead, EC | 3.0× → 1.5×, 3 failures tolerated vs 2 (by construction) |
| Simulation, 1000 fault schedules (about 12 faults in 20 s) | 157 lose an acknowledged write; 0 lease violations |
| Same, without catch-up on promotion | 401 lose an acknowledged write |
| Same, without term-based lease versions | 25 lease violations |

Counts from the simulator are exact and repeatable: same seeds, same result.

Throughput and latency figures were removed from this sheet. They came from
one laptop over loopback, from before the write path was changed, and the raw
results were not kept. Run `bench/` on a quiet machine before quoting any, and
say "on my laptop, over loopback" when you do: every "network" hop is a memory
copy, so replication looks cheaper than it is.

---

## 10. Questions you should ask back

- "How do you handle metadata scale — have you had to shard the namespace?"
  (Shows you know the single-master ceiling and what Colossus/Tectonic did.)
- "Do you run deterministic simulation or Jepsen-style testing in CI?"
- "Where do you sit on the replication-vs-erasure-coding line, and what
  drives the threshold?"

---

## Things NOT to say

- ❌ "It implements Raft consensus." It doesn't. See Q3.
- ❌ "It's production-ready." It's a course project in Python.
- ❌ "I built it all." The base system came from the first commit's author; see
  Credits in the README for which parts are mine.
- ❌ Quoting throughput without saying it's single-machine loopback.
- ❌ "It handles any number of failures." RS(6,3) handles 3. Be precise.
- ❌ Claiming the simulator proves correctness. It tests the protocol *as
  modelled*; it says nothing about threading, gRPC, or real disks.
