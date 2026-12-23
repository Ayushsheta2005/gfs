#!/usr/bin/env python3
"""The table in ADR-007: how often each invariant breaks when a safety rule is
switched off. Each invariant is checked alone, because a run stops at its
first violation and a frequent one would hide the others.

    python -m simulation.table
"""

from concurrent.futures import ProcessPoolExecutor

from simulation import model, runner

SEEDS, BLOCK = 1000, 125
RULES = ('CATCH_UP_ON_PROMOTION', 'ENFORCE_LEADER_LEASE', 'TERM_IN_LEASE_VERSION')
ROWS = [('no rules', RULES)] + [(f'without {r}', (r,)) for r in RULES] + [('all rules', ())]
ALL = list(runner.INVARIANTS)


def violations(job):
    switched_off, name, start = job
    for rule in RULES:
        setattr(model.SimMaster, rule, rule not in switched_off)
    runner.INVARIANTS[:] = [i for i in ALL if i[0] == name]
    return sum(
        runner.run_seed(seed, duration=20.0, n_faults=12, n_ops=40, drop_rate=0.02) is not None
        for seed in range(start, start + BLOCK))


if __name__ == '__main__':
    names = [name for name, _ in ALL]
    starts = range(0, SEEDS, BLOCK)
    print(f'runs out of {SEEDS} that break: ' + ', '.join(names))
    with ProcessPoolExecutor() as pool:
        for label, off in ROWS:
            print(f'{label:32}', *(
                f'{sum(pool.map(violations, [(off, n, s) for s in starts])):5}' for n in names))
