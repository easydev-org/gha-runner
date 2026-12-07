#!/usr/bin/env python3
"""A business-repo orchestration, written purely with the declarative Plan/Task/Job API.

The OSes live HERE (Task(os=...)), not in any YAML. `path` in the workflow points at this folder; this
file (entry) imports sibling modules and drives orchd via GHA_CONTROL. Use `plan.preset(...)` to name a
run group, and dispatch with `targets: <name>` to run just that group.

Run presets:  plan.run(o, targets=os.environ.get("GHA_TARGETS", "all"))  -> "all", a preset, or a Task.
"""
import asyncio
import os

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

# a sibling module in this field would be: from helpers import something  (works via PYTHONPATH=this dir)


def build_plan() -> Plan:
    p = Plan()
    p.add(Task("build", os="ubuntu-latest", jobs=(
        Job("py", kind="python", code='import platform; print("build on", platform.system())'),
    )))
    p.add(Task("test-linux", needs=("build",), os="ubuntu-latest", jobs=(
        Job("t", kind="shell", shell='echo "linux tests"'),
    )))
    p.add(Task("test-mac", needs=("build",), os="macos-latest", jobs=(
        Job("t", kind="shell", shell='echo "mac tests"'),
    )))
    p.add(Task("test-win", needs=("build",), os="windows-latest", jobs=(
        Job("t", kind="shell", shell='echo "win tests"'),
    )))
    # named groups you can dispatch by name
    p.preset("test-all", ["test-linux", "test-mac", "test-win"])
    p.preset("test-fast", ["test-linux"])
    return p


async def main() -> int:
    plan = build_plan()
    async with AsyncOrchestrator.from_env() as o:   # GHA_CONTROL is set by the workflow
        results = await plan.run(o)                  # targets from GHA_TARGETS (all | preset | task)
    ok = True
    for name, tr in results.items():
        state = "SKIPPED" if tr.skipped else ("ok" if tr.ok else "FAILED")
        print(f"  {name:12s} {state} {tr.error[:70]}")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))