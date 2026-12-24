# GFS

A course project: a Python implementation of the ideas in the [Google File System paper](https://research.google/pubs/the-google-file-system/). It separates metadata management from chunk storage and provides a multi-master cluster, a client, and chunk servers that communicate over gRPC.

## Features

- 64 MiB chunks and a hierarchical file namespace.
- Multiple masters with leader election and client leader discovery. Not Raft: see below.
- An fsync'd operation log and checkpoints, so that a master restarts with everything it acknowledged.
- Writes and record appends ordered by a leased primary; chunk versions fence off a primary that was replaced.
- Three-way chunk replication by default, with automatic repair after chunk-server loss.
- Optional Reed–Solomon erasure coding for cold chunks (`6+3` shards by default).
- Client metadata caching, and a deterministic simulator for the election and lease protocol.

## Known limitations

**Acknowledged metadata can be lost on failover.** Leader election uses terms and majority votes, but there is no replicated log. A leader makes an operation durable on its own disk, replies, and pushes its state to the other masters without waiting for them. If it dies first, the operation is missing on the new leader. A leader that is out of touch with the majority refuses changes, so this is limited to the moments around a failure. See [ADR-007](docs/adr/007-deterministic-simulation.md). The same gap can cost data: a new leader that never heard of a chunk treats the chunk servers' copies as garbage and has them deleted.

Also not solved:

- **Some damage to the operation log goes unnoticed.** A record whose contents changed fails its checksum and stops recovery with an error. A damaged *length* field instead looks like a write cut off by a crash, and everything after it is dropped silently. If the newest checkpoint is damaged, recovery falls back to the previous one, and the operations in between are missing.
- **There is a gap after a failover.** Reads and writes of a chunk fail until servers with up-to-date replicas have reported to the new leader. That takes a few seconds if the old leader died, and longer if it hangs, because each chunk server first waits for its heartbeat to the old one to time out (10 s).
- **Votes are not written to disk.** A master that restarts within a term could vote twice.
- **Overwriting a chunk while it is being erasure-coded can lose the overwrite.** The version is not checked again before the replicas are dropped. Erasure coding is off by default. Converted files are read-only, and deleting one leaves its shards on disk.
- **Checksums are not verified on read**, so a corrupted replica is served as it is.
- **No authentication, and chunk handles are not validated.** A crafted handle can reach files outside the storage directory. Run it only on a trusted network.
- **Writes to a chunk pause when one of its servers dies**, for about 10 s, until the master leaves that server out. Every replica in the lease has to confirm a write. The client keeps trying for 15 s. See [ADR-011](docs/adr/011-mutation-order-and-fencing.md).
- **Appends are at-least-once.** A record whose append was retried can appear twice, as in the paper. In the same way, a create that is retried after a timeout can report that the file already exists, and a retried delete that it was not found.
- **A reader can see old data for up to a minute.** Clients cache chunk locations. If one of those servers misses a write and is left out of the next lease, its old copy stays readable until the cache entry expires.
- **A master that cannot write its log stops leading until it is restarted**, even if the disk recovers.
- **An interrupted erasure-coding conversion is not finished later.** Its shards stay on disk next to the replicas.
- **On macOS `fsync` does not flush the drive's own cache**, so "durable" there means across a process crash, not a power cut.

## Requirements

- Python 3.9 or newer (tested on macOS with 3.9.6 and 3.12.15)

Install everything, tests included:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run a local cluster

The local cluster runner starts masters and chunk servers as subprocesses; it does not require Docker:

```bash
python cluster.py --masters 3 --chunkservers 3
```

It prints the cluster's master addresses and current leader. Keep this terminal open; press `Ctrl-C` to stop the cluster. In another terminal, with the same environment activated, connect the interactive client using the printed addresses:

```bash
python client.py 127.0.0.1:PORT1 127.0.0.1:PORT2 127.0.0.1:PORT3
```

Replace the example ports with the master addresses printed by `cluster.py`. The client supports file operations through its interactive prompt. Cluster state and logs are stored under a temporary directory by default. Pass `--root /path/to/data` to the cluster runner to choose a persistent location.

## Run tests

```bash
pytest -q
```

`pytest -q -m "not slow"` leaves out the tests that start real clusters and finishes in seconds. The full suite takes several minutes.

`.github/workflows/tests.yml` runs the fast tests on every push. It was written and checked locally and has not run on GitHub yet.

## Benchmarks

`python bench/bench_concurrent.py` and the other scripts in `bench/` start their own local cluster and write JSON to `bench/results/`. Write and read throughput are reported separately. No results are quoted here: everything runs on one machine over loopback, so the numbers say little about a real network, and they depend heavily on what else the machine is doing.

## Configuration

Runtime settings are centralized in [`gfs_config.py`](gfs_config.py) and can be overridden with environment variables. For example:

```bash
GFS_REPLICATION_FACTOR=3 GFS_STORAGE_MODE=replica python cluster.py
```

The default storage mode is `replica`. Set `GFS_STORAGE_MODE=ec` to enable background conversion of eligible cold chunks to Reed–Solomon shards. The default configuration uses six data shards and three parity shards. See [`gfs_config.py`](gfs_config.py) for all available settings.

## Project layout

| Path | Purpose |
| --- | --- |
| `master.py`, `chunk_server.py`, `client.py` | Core cluster services and interactive client |
| `cluster.py` | Local process-based cluster runner |
| `oplog.py`, `replication.py`, `ec_storage.py`, `ec_manager.py` | Durability, replica repair, and erasure coding |
| `simulation/` | Deterministic fault-injection simulator |
| `tests/` | Unit and integration tests |
| `bench/` | Throughput, concurrency, and metadata benchmarks |
| `docs/adr/` | Architecture decision records |
| `textfiles/DEPLOYMENT.md` | Deployment notes |

For design rationale and known trade-offs, see [`docs/adr/README.md`](docs/adr/README.md), [`docs/INTERVIEW.md`](docs/INTERVIEW.md), and [`PROGRESS.md`](PROGRESS.md).

## Credits

The base system was imported in the first commit (`bc2d6f4`) by GitHub user [aditya-11-gaur](https://github.com/aditya-11-gaur): master, chunk server, client, leader election, chunk leases, and three-way replication with a pipelined data push.

The later commits, by [Ayushsheta2005](https://github.com/Ayushsheta2005), added the operation log and checkpoints, re-replication and garbage collection, erasure coding, the client metadata cache, the simulator, the local cluster runner, the benchmarks, the tests in `tests/` and the design records, and then fixed the ordering, fencing and durability bugs described in ADR-001, ADR-007 and ADR-011.
