#!/usr/bin/env python3
"""Windows/macOS portability check for language jobs + pip.

Runs the same language jobs on ubuntu, windows and macOS:
  pip install requests -> python job imports it
  node inline code
This is the platform-portability proof (argv/script+lang, no POSIX shell assumptions).
"""
import asyncio
from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

USE = ("import requests, sys, platform\n"
       "print('OK', requests.__version__, platform.system(), sys.version.split()[0])\n")


def task(name, os_name):
    return Task(name, os=os_name, jobs=(
        Job("deps", kind="pip", packages=("requests",)),
        Job("use", kind="python", code=USE, needs=("deps",)),
        Job("js", kind="node", code='console.log("NODE", process.platform, process.version)'),
    ))


async def main() -> int:
    plan = Plan().add(task("linux", "ubuntu-latest")).add(task("win", "windows-latest")) \
                 .add(task("mac", "macos-latest"))
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=45)
    ok = True
    for name, tr in results.items():
        js = ", ".join("%s=%s" % (n, "ok" if j.ok else "FAIL") for n, j in tr.jobs.items())
        print("  %-6s ok=%s [%s] %s" % (name, tr.ok, js, tr.error[:120]))
        for jn, jr in tr.jobs.items():
            for ln in (jr.result.output if jr.result else []):
                if "OK " in ln or "NODE " in ln:
                    print("     %s: %s" % (jn, ln.strip()))
            if not jr.ok and jr.error:
                print("     %s ERR: %s" % (jn, jr.error[:160]))
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))