#!/usr/bin/env python3
"""Verify a pip JOB actually makes the library importable by a LATER python job on the same runner.

  Job("deps", kind="pip", packages=("requests",))      # install
  Job("use",  kind="python", code="import requests; ...", needs=("deps",))   # must import it

If the later job cannot import, this fails - which is the real question ("can pip job install?").
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

USE = (
    "import requests, sys\n"
    "print('requests', requests.__version__, 'on', sys.version.split()[0])\n"
)


async def main() -> int:
    plan = (
        Plan()
        .add(Task("linux", os="ubuntu-latest", jobs=(
            Job("deps", kind="pip", packages=("requests",)),
            Job("use", kind="python", code=USE, needs=("deps",)),
        )))
        .add(Task("mac", os="macos-latest", jobs=(
            Job("deps", kind="pip", packages=("requests",)),
            Job("use", kind="python", code=USE, needs=("deps",)),
        )))
    )
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)
    ok = True
    for name, tr in results.items():
        js = ", ".join("%s=%s" % (n, "ok" if j.ok else "FAIL") for n, j in tr.jobs.items())
        print("  %-6s ok=%s [%s]" % (name, tr.ok, js))
        for jn, jr in tr.jobs.items():
            out = (jr.result.output if jr.result else [])
            for ln in out:
                if "requests" in ln:
                    print(f"     {jn}: {ln.strip()}")
            if not jr.ok and jr.error:
                print(f"     {jn} ERR: {jr.error[:200]}")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
