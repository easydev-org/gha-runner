#!/usr/bin/env python3
"""Declarative fan-out with language-specific Job kinds, like shell is.

  kind="shell"   shell="make"
  kind="python"  code="..." | file="x.py" | file="x.py",func="f",kwargs={...} | call="pkg:f"
  kind="node"    code="..." | file="x.js"
  kind="pip"     packages=("requests",) | requirements="ci/req.txt"   (a dedicated install job)
  kind="docker"  action=up|down|pull|run
  kind="file"    action=get|put
  kind="release" action=upload|download

python/node/pip are just job kinds now - no script/ bootstrap written by the user.

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

LIB = '''
import platform
def report(label):
    return f"{label}: {platform.system()}-{platform.machine()}"
'''


async def main() -> int:
    plan = (
        Plan()
        .add(Task("linux", os="ubuntu-latest",
                  upload={"ci/lib.py": LIB},
                  jobs=(
            # a pip job installs a library once on this runner
            Job("deps", kind="pip", packages=("requests",)),
            # a python job: run inline code (like a shell job, but python)
            Job("pycode", kind="python", code='import sys; print("py", sys.version_info[0])',
                needs=("deps",)),
            # a python job: CALL a function inside the uploaded folder
            Job("pycall", kind="python", file="ci/lib.py", func="report", kwargs={"label": "linux"},
                needs=("deps",)),
            # a node job: run inline js
            Job("node", kind="node", code='console.log("node", process.version)'),
        )))
        .add(Task("mac", os="macos-latest",
                  upload={"ci/lib.py": LIB},
                  jobs=(
            Job("deps", kind="pip", packages=("requests",)),
            Job("pycall", kind="python", file="ci/lib.py", func="report", kwargs={"label": "mac"},
                needs=("deps",)),
        )))
    )
    print("levels:", plan.levels())
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)

    ok = True
    for name, tr in results.items():
        js = ", ".join(f"{n}={'ok' if j.ok else 'FAIL'}" for n, j in tr.jobs.items())
        print(f"  {name:6s} runner={tr.jobname:18s} ok={tr.ok} [{js}]")
        for jn, jr in tr.jobs.items():
            if jr.result and jr.result.output:
                print(f"     {jn}: {jr.result.output[-1].strip()}")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
