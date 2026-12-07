#!/usr/bin/env python3
"""Declarative fan-out: describe a Plan (a DAG of Tasks) and let the Scheduler run it.

The Scheduler spawns runners on demand per OS, REUSES a runner that is already up for the next task of
the same OS (sequential deps collapse onto one runner), respects `needs`, retries, and AUTO-RELEASES
runners when done (their jobs end SUCCESS). You never spawn/finish by hand.

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio
import os

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task

BUILD = 'echo "build on $(uname -s)"; echo RESULT: built'
TEST = 'echo "test linux after build -> dependency satisfied"; echo RESULT: tested'
PKG = 'echo "package after both builds"; echo RESULT: packaged'


async def main() -> int:
    plan = (
        Plan()
        .add(Task("build-linux", os="ubuntu-latest", shell=BUILD))
        .add(Task("build-mac",   os="macos-latest",  shell=BUILD))
        .add(Task("test", os="ubuntu-latest", shell=TEST, needs=("build-linux",)))
        .add(Task("package", os="ubuntu-latest", shell=PKG, needs=("build-linux", "build-mac")))
    )
    print("levels:", plan.levels())
    print("critical path:", plan.critical_path())

    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)

    for name, tr in results.items():
        print(f"  {name:12s} on {tr.os:16s} runner={tr.jobname:18s} ok={tr.ok} exit={tr.result.exit if tr.result else '?'}")
    return 0 if all(tr.ok for tr in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
