# GFS

A distributed file system in Python and gRPC that implements the ideas of the [Google File System paper](https://research.google/pubs/the-google-file-system/): a cluster of masters holds the metadata, chunk servers hold replicated 64 MiB chunks, and clients read and write the chunks directly.

This is a course project. It started from a base system by [aditya-11-gaur](https://github.com/aditya-11-gaur); see [Credits](#credits) for who wrote what.

## What is interesting here

- **A deterministic simulator that found real bugs.** The election, lease and metadata-push protocol runs in one thread on virtual time, with crashes, pauses, partitions and lost messages all derived from one seed. Any failure replays exactly and is reduced to a few faults. It found two primaries on one chunk after a partition, and it measures how often the design still loses a confirmed write. [ADR-007](docs/adr/007-deterministic-simulation.md)
- **Writes that stay in order when the primary changes.** The primary applies one mutation at a time per chunk. Every lease has a higher version than all earlier ones, across failovers and restarts, so chunk servers refuse a primary that was replaced. A write is confirmed only when every replica in the lease has it. [ADR-011](docs/adr/011-mutation-order-and-fencing.md)
- **Metadata that survives a crash and restart of the master.** Each operation goes to a checksummed log and is fsync'd before the client gets its answer. Checkpoints keep the log short. [ADR-001](docs/adr/001-operation-log.md)
- **Erasure coding written from scratch.** Reed–Solomon over GF(2⁸) with numpy tables. Cold chunks can be converted in the background from three replicas to 6 data and 3 parity shards. [ADR-005](docs/adr/005-erasure-coding.md)

It also has automatic re-replication after a chunk server is lost, garbage collection of deleted chunks, record append, a directory tree, and a client-side metadata cache.

**What it is not:** the masters elect a leader as in Raft, but there is no replicated log, so this is not consensus. An operation that was already confirmed can be lost when another master takes over. [Known limitations](#known-limitations) has the details.

## Results

How many of 1,000 random fault schedules break a rule, with each safety rule switched off in turn:

| Configuration | A confirmed write was lost | Lease versions out of order |
| --- | ---: | ---: |
| None of the three rules | 464 | 382 |
| Without catch-up when a new leader starts | 401 | 0 |
| Without the leader lease | 175 | 56 |
| Without the term in lease versions | 157 | 25 |
| All three, as shipped | **157** | **0** |

`python -m simulation.table` prints these numbers; they are the same on every run. Each schedule has 12 faults in 20 virtual seconds, which is far harsher than real life, so this is not a failure rate. The remaining 157 need a replicated log to fix. The simulator tests a model of the protocol, not `master.py` itself.

Storage per byte of data is 3× with replication and 1.5× after conversion to 6+3 shards, which survive the loss of any three servers instead of two.

There are no throughput figures here. Everything has only been run on one machine over loopback, so they would say little about a real network, and they depend heavily on what else the machine is doing. The scripts in `bench/` measure it on yours.

## Architecture

```mermaid
flowchart LR
    CLIENT["Client<br/>metadata cache"]

    subgraph M["Masters"]
        LEADER["Leader"]
        FOLLOWERS["Followers"]
        LOG[("Log and<br/>checkpoints")]
    end

    subgraph CS["Chunk servers"]
        S1["Replica"]
        S2["Primary replica"]
        S3["Replica"]
    end

    CLIENT -->|"names, locations,<br/>leases"| LEADER
    LEADER -->|"fsync before reply"| LOG
    LEADER -.->|"heartbeats, state<br/>(not waited for)"| FOLLOWERS
    CLIENT ==>|"data"| S1
    S1 ==> S2
    S2 ==> S3
    CS -->|"heartbeat: chunks<br/>and versions"| LEADER
```

- **Masters** keep the whole namespace and the chunk map in memory. One is elected leader and answers clients; the others receive its state after each change. Each master keeps its own log and checkpoints on disk.
- **Chunk servers** store each chunk as a file, with its version next to it. They report what they hold in every heartbeat, and the leader's reply tells them what to copy, delete or erasure-code.
- **The client** finds the leader, asks it where chunks are, and then talks to the chunk servers directly. It follows a failover on its own.

### How a write works

```mermaid
sequenceDiagram
    participant L as Leader
    participant C as Client
    participant P as Primary
    participant S as Secondaries

    C->>L: RequestLease(chunk)
    Note over L: for a new lease: log the<br/>version and replicas, fsync
    L-->>C: primary, replicas, version
    C->>P: PushData, passed along the chain
    P->>S: PushData
    S-->>P: buffered
    P-->>C: buffered on all
    C->>P: WriteChunk(version)
    Note over P: lock the chunk, check the<br/>version, pick a serial<br/>number, apply it
    P->>S: apply (serial number, data)
    S-->>P: done, or refused as stale
    P-->>C: success if every replica has it
    C->>L: UpdateChunkSize
    Note over L: log, fsync
    L-->>C: ok
```

The primary is not always first in the chain; the client orders the replicas by network distance. If a replica fails, the client reports it and gets a new lease with a higher version and without that server. The leader later has the chunk copied to another one.

## Quickstart

You need Python 3.9 or newer. It was tested on macOS with 3.9.6 and 3.12.15, and CI runs the fast tests on Linux with 3.9 and 3.12.

```bash
git clone https://github.com/Ayushsheta2005/gfs.git
cd gfs
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Start three masters and three chunk servers as local processes. Docker is not needed:

```bash
python cluster.py --masters 3 --chunkservers 3
```

It prints the addresses of the masters. Leave it running and connect the interactive client from a second terminal, with the same environment activated:

```bash
python client.py 127.0.0.1:PORT1 127.0.0.1:PORT2 127.0.0.1:PORT3
```

```text
gfs> mkdir /logs
gfs> create /logs/a.txt
gfs> write /logs/a.txt hello
gfs> append /logs/a.txt world
gfs> read /logs/a.txt
```

`help` lists the other commands. `Ctrl-C` in the first terminal stops the cluster. Its files and logs are in a temporary directory; `--root /path/to/data` puts them somewhere else.

## Tests

```bash
pytest -q -m "not slow"     # unit tests and the simulator, takes seconds
pytest -q                   # also starts real clusters and kills processes, takes minutes
```

`.github/workflows/tests.yml` runs the fast tests on every push. The cluster tests are started by hand from the Actions tab.

The tests on real processes use a 4+2 erasure code to need fewer servers. The 6+3 code is tested in `tests/test_reedsolomon.py`.

## Known limitations

**Acknowledged metadata can be lost on failover.** Leader election uses terms and majority votes, but there is no replicated log. A leader makes an operation durable on its own disk, replies, and pushes its state to the other masters without waiting for them. If it dies first, the operation is missing on the new leader. A leader that is out of touch with the majority refuses changes, so this is limited to the moments around a failure. See [ADR-007](docs/adr/007-deterministic-simulation.md). The same gap can cost data: a new leader that never heard of a chunk treats the chunk servers' copies as garbage and has them deleted.

Also not solved:

- **Some damage to the operation log goes unnoticed.** A record whose contents changed fails its checksum and stops recovery with an error. A damaged *length* field instead looks like a write cut off by a crash, and everything after it is dropped silently. If the newest checkpoint is damaged, recovery falls back to the previous one, and the operations in between are missing.
- **There is a gap after a failover.** Reads and writes of a chunk fail until servers with up-to-date replicas have reported to the new leader. That takes a few seconds if the old leader died, and longer if it hangs, because each chunk server first waits for its heartbeat to the old one to time out (10 s).
- **Votes are not written to disk.** A master that restarts within a term could vote twice.
- **Overwriting a chunk while it is being erasure-coded can lose the overwrite.** The version is not checked again before the replicas are dropped. Erasure coding is off by default. Converted files are read-only, and deleting one leaves its shards on disk.
- **Secondaries receive the data of every write twice.** The client pushes it along the chain of replicas, and then the primary sends it to them again with the order to apply it. In the paper that second message carries no data.
- **Checksums are not verified on read**, so a corrupted replica is served as it is.
- **No authentication, and chunk handles are not validated.** A crafted handle can reach files outside the storage directory. Run it only on a trusted network.
- **Writes to a chunk pause when one of its servers dies**, for about 10 s, until the master leaves that server out. Every replica in the lease has to confirm a write. The client keeps trying for 30 s. See [ADR-011](docs/adr/011-mutation-order-and-fencing.md).
- **Appends are at-least-once.** A record whose append was retried can appear twice, as in the paper. In the same way, a create that is retried after a timeout can report that the file already exists, and a retried delete that it was not found.
- **A reader can see old data for up to a minute.** Clients cache chunk locations. If one of those servers misses a write and is left out of the next lease, its old copy stays readable until the cache entry expires.
- **A master that cannot write its log stops leading until it is restarted**, even if the disk recovers.
- **An interrupted erasure-coding conversion is not finished later.** Its shards stay on disk next to the replicas.
- **On macOS `fsync` does not flush the drive's own cache**, so "durable" there means across a process crash, not a power cut.

## Design decisions

Each record in [`docs/adr/`](docs/adr/README.md) says what the problem was, what the paper and later systems do, what was chosen and rejected, and what it cost. Good ones to start with:

- [ADR-007](docs/adr/007-deterministic-simulation.md): the simulator, the bugs it found, and the one it could not see.
- [ADR-011](docs/adr/011-mutation-order-and-fencing.md): write order, versions, and which replicas the master trusts.
- [ADR-002](docs/adr/002-group-commit.md): batching fsyncs, which made the master slower and is off by default.

## Configuration

All settings are in [`gfs_config.py`](gfs_config.py), and environment variables override them:

```bash
GFS_REPLICATION_FACTOR=3 GFS_HEARTBEAT_INTERVAL=2 python cluster.py
```

Erasure coding is off by default. It puts each of the 9 shards on a different server, so it needs at least nine chunk servers; with fewer, chunks stay replicated. This converts chunks that have not been written for 15 seconds:

```bash
GFS_STORAGE_MODE=ec GFS_EC_WARM_AFTER=15 python cluster.py --chunkservers 9
```

## Benchmarks

`python bench/bench_concurrent.py` and the other scripts in `bench/` start their own local cluster and write JSON to `bench/results/`. Write and read throughput are reported separately.

## Project layout

| Path | Purpose |
| --- | --- |
| `master.py`, `chunk_server.py`, `client.py` | The three parts of the system, and the interactive client |
| `gfs.proto` | gRPC messages and services |
| `cluster.py` | Runs a local cluster as subprocesses |
| `oplog.py` | Operation log and checkpoints |
| `replication.py` | Re-replication and garbage collection |
| `reedsolomon.py`, `ec_storage.py`, `ec_manager.py` | Erasure code, shard storage, conversion and repair |
| `metacache.py` | Client metadata cache |
| `simulation/` | Deterministic fault-injection simulator |
| `tests/` | Unit and integration tests |
| `bench/` | Throughput, concurrency, cache and metadata benchmarks |
| `docs/adr/` | Architecture decision records |
| `ada/` | Scripts for running on a SLURM cluster (not run yet) |
| `textfiles/DEPLOYMENT.md` | Notes on running it with Docker on several machines |

[`PROGRESS.md`](PROGRESS.md) is the working log, with the bugs found along the way.

## Credits

The base system was imported in the first commit (`bc2d6f4`) by GitHub user [aditya-11-gaur](https://github.com/aditya-11-gaur): master, chunk server, client, leader election, chunk leases, and three-way replication with a pipelined data push.

The later commits, by [Ayushsheta2005](https://github.com/Ayushsheta2005), added the operation log and checkpoints, re-replication and garbage collection, erasure coding, the client metadata cache, the simulator, the local cluster runner, the benchmarks, the tests in `tests/` and the design records, and then fixed the ordering, fencing and durability bugs described in ADR-001, ADR-007 and ADR-011.
