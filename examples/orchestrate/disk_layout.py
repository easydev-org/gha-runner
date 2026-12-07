#!/usr/bin/env python3
"""Spin up MANY runners in parallel and dump each one's DISK LAYOUT (root + any second disk).

Purpose: show empirically whether linux/windows/macOS have a second disk, and how it varies per job.
Each Task declares NO deps, so they all run at once (one runner per Task). We read the probe caps that
the scheduler already measured per Task and print root free, scratch path/size, and every filesystem.
"""
import asyncio
import json

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


def n(name, os_name):
    return Task(name, os=os_name, jobs=(Job("ping", shell="echo hi"),))


async def main() -> int:
    # 4 ubuntu + 2 windows + 2 mac, all in the same level -> 8 runners at once.
    plan = Plan()
    for i in range(4):
        plan.add(n(f"linux{i}", "ubuntu-latest"))
    for i in range(2):
        plan.add(n(f"win{i}", "windows-latest"))
    for i in range(2):
        plan.add(n(f"mac{i}", "macos-latest"))

    print("levels:", plan.levels())
    async with AsyncOrchestrator.from_env() as o:
        sched = __import__("gharunner.plan", fromlist=["Scheduler"]).Scheduler(o, max_per_os=8)
        results = await sched.run(plan, idle_timeout=45)

    # the Runner objects hold the measured caps; map jobname -> caps
    caps_by_job = {r.child.jobname: r.caps for r in sched.runners}
    for name, tr in results.items():
        caps = caps_by_job.get(tr.jobname, {})
        scratch = caps.get("scratch_path") or "(none)"
        print(f"  {name:7s} os={caps.get('os','?'):8s} root={caps.get('disk_gb',0):6g}GB  "
              f"scratch={scratch} {caps.get('scratch_gb',0):6g}GB  ok={tr.ok}")
        for d in (caps.get("disks") or []):
            print(f"      disk {d.get('path'):12s} {d.get('avail_gb',0):6g}GB")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))