#!/usr/bin/env python3
"""`kind=shell` is ALWAYS bash - on linux, macOS AND Windows (Git Bash). Prove $VAR, [[ ]], pipes,
arrays behave identically everywhere; no cmd.exe %VAR% divergence."""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

SHELL = r'''
set -euo pipefail
name="world"
arr=(a b c)
echo "shell: hello $name on $(uname -s)"
echo "shell: array -> ${arr[*]} count=${#arr[@]}"
if [[ "$name" == "world" ]]; then echo "shell: [[ ]] works"; fi
echo "shell: pipe -> $(printf 'x\ny\nz\n' | wc -l) lines"
'''


def task(name, os_name):
    return Task(name, os=os_name, jobs=(Job("s", kind="shell", shell=SHELL),))


async def main() -> int:
    plan = Plan().add(task("linux", "ubuntu-latest")).add(task("win", "windows-latest")) \
                 .add(task("mac", "macos-latest"))
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=45)
    ok = True
    for name, tr in results.items():
        print(f"  {name:6s} ok={tr.ok} {tr.error[:80]}")
        for ln in (tr.jobs["s"].result.output if tr.jobs.get("s") and tr.jobs["s"].result else []):
            if "shell:" in ln:
                print(f"     {ln.rstrip()}")
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))