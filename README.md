# GFS

A Python implementation of the ideas in the [Google File System paper](https://research.google/pubs/the-google-file-system/). It separates metadata management from chunk storage and provides a multi-master cluster, a client, and chunk servers that communicate over gRPC.

## Features

- 64 MiB chunks and a hierarchical file namespace.
- Multiple masters with leader election and client leader discovery.
- Lease-ordered mutations, a checksummed operation log, and crash recovery.
- Three-way chunk replication by default, with automatic repair after chunk-server loss.
- Optional Reed–Solomon erasure coding for cold chunks (`6+3` shards by default).
- Client metadata caching and a deterministic simulator for exploring failures.

**Consistency limitation:** master leader election is not a replicated consensus log. Metadata mutations are persisted locally before a master replies, but are not committed by a majority of masters. A master crash or failover can therefore lose acknowledged metadata operations in some failure schedules. See [ADR-007](docs/adr/007-deterministic-simulation.md) for the measured behavior and design details.

## Requirements

- Python 3.9 or newer
- `pip`
- NumPy (used by the Reed–Solomon implementation and its tests)

Install the project and test dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt numpy pytest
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

The suite includes unit tests, real-process integration tests, crash/recovery scenarios, erasure-coding tests, and deterministic simulation tests.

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
