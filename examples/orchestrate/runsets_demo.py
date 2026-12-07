#!/usr/bin/env python3
"""RUN SETS + conditional Tasks + multi-path repeat.

Define all Tasks once, then choose WHAT to run at dispatch time:
  plan.preset("check",   ["lint", "test"])     # a named run set
  plan.preset("compile", ["build"])
  plan.run(orch, targets="compile")            # run just that set (+ its dependencies)
  plan.run(orch, targets="all")                # everything
  plan.run(orch, targets="lint")               # a single task
  plan.run(orch, targets=["check", "build"])   # several

Dynamic triggering: a Task's `when(ctx)` predicate runs at dispatch (after its needs). Here "regen"
regenerates code ONLY if "detect" reported the proto changed.

Multi-path: `repeat=3` runs a Task three times IN PARALLEL on three runners (correctness / flakiness).

This script runs THREE selections in sequence to show each: "check", "compile", and a repeat task.
"""
import asyncio
import os
import sys

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


def only_if_proto_changed(ctx):
    # dynamic: a prior task's output decides whether we regenerate
    return "proto changed" in ctx.output("detect", "diff")


def build_plan():
    p = Plan()
    p.add(Task("detect", jobs=(
        Job("diff", kind="shell", shell='echo "proto changed: yes"   # pretend: run git diff here'),
    )))
    p.add(Task("regen", needs=("detect",), when=only_if_proto_changed, jobs=(
        Job("gen", kind="shell", shell='echo "regenerating proto code"'),
    )))
    p.add(Task("build", needs=("regen",), jobs=(
        Job("b", kind="shell", shell='echo "compiling"'),
    )))
    p.add(Task("lint", jobs=(
        Job("l", kind="shell", shell='echo "linting"'),
    )))
    p.add(Task("test", needs=("build",), repeat=3, jobs=(
        Job("t", kind="shell", shell='echo "test copy on host=$(hostname)"'),
    )))
    # named run sets
    p.preset("check", ["lint", "test"])
    p.preset("compile", ["build"])
    return p


async def show(o, plan, targets):
    print(f"\n=== targets={targets!r} ===")
    res = await plan.run(o, targets=targets)
    for name in plan.select(targets):
        tr = res.get(name)
        if tr is None:
            continue
        state = "SKIPPED" if tr.skipped else ("ok" if tr.ok else "FAILED")
        extra = f" x{len(tr.variants)}" if tr.variants else ""
        print(f"  {name:8s} {state}{extra}  {tr.error[:70]}")
        if tr.variants:  # repeat>1: show each parallel copy's runner + output
            for v in tr.variants:
                out = v.output("t").strip().replace(chr(10), " ")
                print(f"      copy runner={v.jobname:16s} ok={v.ok}  {out}")


async def main() -> int:
    async with AsyncOrchestrator.from_env() as o:
        await show(o, build_plan(), "compile")     # detect -> regen (when true) -> build
        await show(o, build_plan(), "lint")        # a single task, nothing else
        await show(o, build_plan(), "check")       # lint + test (test repeat=3)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))