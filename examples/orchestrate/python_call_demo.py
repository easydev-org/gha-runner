#!/usr/bin/env python3
"""Declarative fan-out showing the three things this round added:

  1. Job(kind="python", file=..., func=..., kwargs=...) - call a FUNCTION inside an uploaded folder,
     no script file written by the user; the fixed bootstrap imports and calls it.
  2. Task.pip / Task.setup - install libraries ON each runner before its jobs (once per runner).
  3. Task.upload / Task.download - send a folder, pull files back.

Run where orchd is running (prints GHA_CONTROL=...).
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

# a module we upload and then CALL (not run as a script)
LIB = '''
import platform
def report(label, extra=""):
    return f"{label}: {platform.system()}-{platform.machine()} {extra}".strip()
'''


async def main() -> int:
    plan = (
        Plan()
        .add(Task("linux", os="ubuntu-latest",
                  upload={"ci/lib.py": LIB},
                  download=("out/r.txt",),
                  jobs=(
            # call lib.report(...) - pip is on the JOB, so only the runner that runs this job installs
            Job("report", kind="python", file="ci/lib.py", func="report",
                kwargs={"label": "linux", "extra": "via-sdk"},
                pip=("requests",), setup="echo deps-ready"),
            Job("write", kind="shell",
                shell='mkdir -p out && echo hi > out/r.txt && echo RESULT: wrote', needs=("report",)),
        )))
        .add(Task("mac", os="macos-latest",
                  upload={"ci/lib.py": LIB},
                  jobs=(
            Job("report", kind="python", file="ci/lib.py", func="report", kwargs={"label": "mac"},
                pip=("requests",)),
        )))
    )
    print("levels:", plan.levels())
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=60)

    ok = True
    for name, tr in results.items():
        js = ", ".join(f"{n}={'ok' if j.ok else 'FAIL('+ (j.error or '')[:120] +')'}" for n, j in tr.jobs.items())
        extra = f" downloads={tr.downloads}" if tr.downloads else ""
        print(f"  {name:6s} runner={tr.jobname:18s} ok={tr.ok} [{js}]{extra}")
        # show the python job's printed return value
        r = tr.jobs.get("report")
        if r and r.result and r.result.output:
            print("     report() ->", r.result.output[-1].strip())
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
