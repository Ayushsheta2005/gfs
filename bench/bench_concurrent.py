#!/usr/bin/env python3
"""Concurrent client scaling.

Separate *processes*, not threads: under the GIL a thread-based client sweep
measures the client's own contention rather than the cluster's capacity, and
flattens the curve for the wrong reason.
"""
import json, multiprocessing as mp, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bench.harness import Results, throughput_mbps, percentiles
from cluster import LocalCluster
import logging
logging.getLogger().setLevel(logging.ERROR)

PER_CLIENT_MB = int(os.environ.get('GFS_BENCH_CLIENT_MB', '8'))
LEVELS = [int(x) for x in os.environ.get('GFS_BENCH_CLIENTS', '1,2,4,8,16,32').split(',')]


def worker(args):
    """One client process: write its own file, or read it back and verify."""
    addrs, idx, size_mb, level, phase = args
    import logging as lg
    lg.getLogger().setLevel(lg.ERROR)
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from client import MultiMasterGFSClient
    try:
        cl = MultiMasterGFSClient(addrs)
        payload = bytes([idx % 256]) * (size_mb * 1024 * 1024)
        # Level must be in the path: reusing a name across levels makes
        # CreateFile fail with 'already exists' and looks like a
        # concurrency failure when it is just the benchmark's own bug.
        path = f'/bench/n{level}/conc_{idx}.bin'
        start = time.time()
        if phase == 'write':
            if not cl.create_file(path):
                return {'idx': idx, 'ok': False, 'why': 'create'}
            ok = cl.write_file(path, payload, 0)
        else:
            ok = cl.read_file(path) == payload
        end = time.time()
        return {'idx': idx, 'ok': ok, 'why': phase, 'start': start, 'end': end,
                's': end - start}
    except Exception as e:
        return {'idx': idx, 'ok': False, 'why': f'{type(e).__name__}: {e}'}


def main():
    res = Results('concurrent')
    c = LocalCluster(masters=3, chunkservers=4, log_level='ERROR')
    c.start()
    addrs = c.all_master_addresses
    try:
        for n in LEVELS:
            # Everyone writes, then everyone reads. Adding the two together,
            # as this did before, gives a figure that is neither.
            with mp.Pool(processes=n) as pool:
                for phase in ('write', 'read'):
                    jobs = [(addrs, i, PER_CLIENT_MB, n, phase) for i in range(n)]
                    out = pool.map(worker, jobs, chunksize=1)
                    good = [o for o in out if o['ok']]
                    # First start to last finish, so process start-up and
                    # imports are not counted.
                    wall = (max(o['end'] for o in good) - min(o['start'] for o in good)
                            if good else 0)
                    p = percentiles([o['s'] for o in good])
                    res.add(clients=n, phase=phase,
                            succeeded=f'{len(good)}/{n}',
                            aggregate_mbps=throughput_mbps(
                                len(good) * PER_CLIENT_MB * 1024 * 1024, wall),
                            wall_s=round(wall, 2),
                            p50_s=round(p.get('p50', 0), 3),
                            p95_s=round(p.get('p95', 0), 3),
                            load_avg=round(os.getloadavg()[0], 1),
                            failures=[o['why'] for o in out if not o['ok']][:2])
    finally:
        c.destroy()
    res.save({'per_client_mb': PER_CLIENT_MB})


if __name__ == '__main__':
    mp.set_start_method('spawn', force=True)
    main()
