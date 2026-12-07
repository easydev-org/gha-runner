#!/usr/bin/env python3
"""Sample the ubuntu disk layout across MANY parallel runners: how often is there a /mnt second disk?"""
import asyncio
from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job, Scheduler

N = 12


async def main() -> int:
    plan = Plan()
    for i in range(N):
        plan.add(Task(f"u{i:02d}", os="ubuntu-latest", jobs=(Job("ping", shell="echo hi"),)))
    async with AsyncOrchestrator.from_env() as o:
        sched = Scheduler(o, max_per_os=12, idle_timeout=30)
        results = await sched.run(plan)
    caps_by_job = {r.child.jobname: r.caps for r in sched.runners}
    dual = 0
    for name in sorted(results):
        tr = results[name]
        caps = caps_by_job.get(tr.jobname, {})
        sp = caps.get("scratch_path") or "-"
        if caps.get("scratch_path"):
            dual += 1
        print(f"  {name:5s} root={caps.get('disk_gb',0):6g}GB scratch={sp:8s} {caps.get('scratch_gb',0):6g}GB")
    print(f"\n{dual}/{N} ubuntu runners had a SECOND disk (/mnt).")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))