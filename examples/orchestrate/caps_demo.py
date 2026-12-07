#!/usr/bin/env python3
"""Task-dimension CAPABILITY PROBE demo.

Each Task, once assigned a runner and before any Job runs, is measured on the agent:
  os / arch / python / node / docker / kvm / mem_gb / disk_gb   (disk_gb = the default work drive)

A Task declares what it needs (Task.needs_caps and/or Job.needs_caps, and job KINDS imply some:
python/pip -> python, node -> node, docker -> docker). If a requirement is missing, that Task FAILS
immediately - its Jobs are skipped, never run - and every Task that depends on it is SKIPPED (no runner
is even allocated for it). Better to stop up front than to die halfway.

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


async def main() -> int:
    plan = (
        Plan()
        # A normal Task: python + node everywhere. Implicit caps: python (from the python job), node.
        .add(Task("ok", os="ubuntu-latest", jobs=(
            Job("py", kind="python", code='import sys; print("py", sys.version.split()[0])'),
            Job("js", kind="node", code='console.log("node", process.version)'),
        )))
        # This Task REQUIRES docker. On ubuntu it passes; on macOS (no docker) it fails up front.
        .add(Task("needs-docker", os="macos-latest", needs_caps=("docker",), jobs=(
            Job("up", kind="docker", action="up", dir="ci"),
        )))
        # Depends on the docker Task: since that Task fails/skips on macOS, this one is SKIPPED too.
        .add(Task("after", needs=("needs-docker",), jobs=(
            Job("go", shell="echo should-not-run"),
        )))
        # This Task REQUIRES docker on UBUNTU (docker present) -> passes, then uses it.
        .add(Task("docker-ok", os="ubuntu-latest", needs_caps=("docker", "mem_gb>=4"), jobs=(
            Job("pull", kind="docker", action="pull", image="alpine:3.20"),
            Job("kvm?", shell="echo docker-present"),
        )))
        # A Task that demands more RAM than any runner has -> fails fast.
        .add(Task("oom", os="ubuntu-latest", needs_caps=("mem_gb>=999",), jobs=(
            Job("x", shell="echo x"),
        )))
    )
    print("levels:", plan.levels())
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=45)

    for name, tr in results.items():
        if tr.skipped:
            state = "SKIPPED"
        elif tr.ok:
            state = "ok"
        else:
            state = "FAILED"
        print(f"  {name:14s} {state:8s} {tr.error}")
        for jn, jr in tr.jobs.items():
            tag = "ok" if jr.ok else "skip/fail"
            print(f"      {jn}: {tag} {(jr.error or '')[:90]}")
            if jr.ok and jr.result:
                for ln in jr.result.output[-2:]:
                    print(f"        {ln.strip()}")

    # Expected: ok=ok; needs-docker fails (macOS); after SKIPPED; oom fails.
    expect = (results["ok"].ok and results["docker-ok"].ok and results["needs-docker"].failed
              and results["after"].skipped and results["oom"].failed)
    return 0 if expect else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))