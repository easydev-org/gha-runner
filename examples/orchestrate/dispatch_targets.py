#!/usr/bin/env python3
"""Dispatch-input test: the workflow `targets` input -> GHA_TARGETS -> plan.run() with NO targets arg
reads it, so the SAME script runs a different SUBSET depending on what the operator chose.

Tasks: lint (standalone), build (needs detect), detect. Presets: "fast" = [lint].
Run this with `-f targets=<X>` and it only runs that subset (see which tasks actually ran)."""
import asyncio
import os

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


def build_plan():
    p = Plan()
    p.add(Task("detect", jobs=(Job("d", kind="shell", shell="echo detect"),)))
    p.add(Task("build", needs=("detect",), jobs=(Job("b", kind="shell", shell="echo build"),)))
    p.add(Task("lint", jobs=(Job("l", kind="shell", shell="echo lint"),)))
    p.add(Task("deploy", needs=("build",), jobs=(Job("dp", kind="shell", shell="echo deploy"),)))
    p.preset("fast", ["lint"])
    p.preset("ci", ["lint", "deploy"])
    return p


async def main() -> int:
    plan = build_plan()
    tgt = os.environ.get("GHA_TARGETS", "<unset -> all>")
    print("dispatch GHA_TARGETS =", tgt)
    async with AsyncOrchestrator.from_env() as o:
        res = await plan.run(o)          # no targets= -> reads GHA_TARGETS
    ran = [n for n in res if not res[n].skipped]
    print("tasks that RAN:", ran)
    print("tasks NOT run:", [n for n in plan.names() if n not in res])
    for n in res:
        print(f"  {n:8s} scheduled ran={not res[n].skipped} ok={res[n].ok}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))