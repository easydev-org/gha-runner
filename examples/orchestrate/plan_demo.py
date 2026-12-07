#!/usr/bin/env python3
"""Declarative fan-out with the Job/Task/Plan model.

A Task is what ONE runner does: a set of JOBS (each an action - here all shell), some dependent
(`needs`), some parallel. A Plan is a DAG of Tasks across runners. The Scheduler spawns runners on
demand, reuses an idle one for a later Task of the same OS, runs a Task's independent Jobs in PARALLEL on
its runner, honours Job/Task `needs`, and releases runners when done (jobs end SUCCESS).

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


async def main() -> int:
    plan = (
        Plan()
        .add(Task("build-linux", os="ubuntu-latest", jobs=(
            Job("prepare", shell='echo "prepare on $(uname -s)"'),
            # compile and lint both only need prepare -> run in parallel on the same runner
            Job("compile", shell='echo compile; echo RESULT: built', needs=("prepare",)),
            Job("lint", shell='echo lint; echo RESULT: lint-ok', needs=("prepare",)),
            Job("unit", shell='echo unit-test; echo RESULT: tested', needs=("compile",)),
        )))
        .add(Task("build-mac", os="macos-latest", jobs=(
            Job("build", shell='echo "build on $(uname -s)"; echo RESULT: mac-built'),
        )))
        .add(Task("package", os="ubuntu-latest", needs=("build-linux", "build-mac"), jobs=(
            Job("tar", shell='echo package after both builds; echo RESULT: packaged'),
        )))
    )
    print("task levels:", plan.levels())
    print("job levels (build-linux):", plan["build-linux"].job_levels())

    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)

    ok = True
    for name, tr in results.items():
        jobs = ", ".join(f"{n}={'ok' if j.ok else 'FAIL'}" for n, j in tr.jobs.items())
        print(f"  {name:12s} runner={tr.jobname:18s} ok={tr.ok}  [{jobs}]")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
