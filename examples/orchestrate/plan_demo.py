#!/usr/bin/env python3
"""Declarative fan-out with Job/Task/Plan - showing docker + file jobs too.

A Task is what ONE runner does: a DAG of Jobs. A Job's `kind` is the action:
  shell / script / docker(up|down|pull|run) / file(get|put) / release(upload|download).

Here: on linux, bring up a compose env and pull an image (parallel), run a container, write a small
config file, and pull a small file back - then a mac task, then a final task that depends on both.

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

COMPOSE = "services:\n  hello:\n    image: alpine:3.20\n    command: ['sh','-c','echo compose-ran']\n"


async def main() -> int:
    plan = (
        Plan()
        .add(Task("build-linux", os="ubuntu-latest",
                  upload={"compose.yaml": COMPOSE},
                  download=("out/result.txt",),
                  jobs=(
            Job("up", kind="docker", action="up", dir=".", build=True, detach=True),
            Job("img", kind="docker", action="pull", image="alpine:3.20"),
            # write a small config file (inline)
            Job("cfg", kind="file", action="put", content="key=value\n", dst="cfg/app.conf"),
            # run a throwaway container (only after the image is pulled)
            Job("run", kind="docker", action="run", image="alpine:3.20",
                command="sh -c 'echo container-ok'", needs=("img",)),
            # produce a file and declare it for the task's `download` list
            Job("work", kind="shell",
                shell='mkdir -p out && echo built > out/result.txt && echo RESULT: worked',
                needs=("up",)),
        )))
        .add(Task("build-mac", os="macos-latest", jobs=(
            Job("build", kind="shell", shell='echo "mac $(uname -s)"; echo RESULT: mac-ok'),
        )))
        .add(Task("package", os="ubuntu-latest", needs=("build-linux", "build-mac"), jobs=(
            Job("tar", kind="shell", shell='echo package; echo RESULT: packaged'),
        )))
    )
    print("task levels:", plan.levels())
    print("job levels (build-linux):", plan["build-linux"].job_levels())

    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)

    ok = True
    for name, tr in results.items():
        jobs = ", ".join(f"{n}={'ok' if j.ok else 'FAIL'}" for n, j in tr.jobs.items())
        extra = f" downloads={tr.downloads}" if tr.downloads else ""
        print(f"  {name:12s} runner={tr.jobname:18s} ok={tr.ok}  [{jobs}]{extra}")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
