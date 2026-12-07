#!/usr/bin/env python3
"""cmd vs powershell vs bash vs shell on a Windows runner - as separate JOB KINDS.

  kind=shell       a line through the agent's OS shell (Windows: cmd.exe)  -> NOT for multi-line/quoting
  kind=cmd         a WHOLE .bat script, run by cmd.exe (Windows only)
  kind=powershell  a WHOLE .ps1 script, run by pwsh (PS7) or powershell.exe
  kind=bash        a WHOLE bash script, run by bash (Git Bash on Windows)

cmd/powershell/bash take `code=` written in a Python triple-quoted string: no shell escaping.
On a NON-Windows runner, kind=cmd fails fast (capability 'cmd' is absent) - that is shown on linux too.
"""
import asyncio

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

CMD = r'''
@echo off
echo cmd: hello %USERNAME%
echo cmd: home is %USERPROFILE%
echo cmd: quoted "a & b | c" and caret ^& literal
if exist "%TEMP%" (echo cmd: temp exists) else (echo cmd: no temp)
'''

PS = r'''
$name = "windows"
Write-Output "ps: hello $name ($env:USERNAME)"
Write-Output 'ps single quotes literal: $name $(1+1)'
Write-Output "ps path: C:\Users\some\dir"
'''

BASH = r'''
echo "bash: hello $USER / $(uname -s)"
echo 'bash single quotes literal: $USER $(whoami)'
'''


def win_task():
    return Task("win", os="windows-latest", jobs=(
        Job("cmd", kind="cmd", code=CMD),
        Job("ps", kind="powershell", code=PS),
        Job("bash", kind="bash", code=BASH),
        Job("shell", kind="shell", shell="echo shell-line & echo via cmd.exe"),
    ))


def linux_task():
    # cmd is Windows-only -> this task fails fast on linux without running anything
    return Task("linux", os="ubuntu-latest", needs_caps=("cmd",),
                jobs=(Job("x", kind="cmd", code="echo hi"),))


async def main() -> int:
    plan = Plan().add(win_task()).add(linux_task())
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=45)
    for name, tr in results.items():
        state = "SKIPPED" if tr.skipped else ("ok" if tr.ok else "FAILED")
        print(f"  {name} {state} {tr.error[:80]}")
        for jn, jr in tr.jobs.items():
            for ln in (jr.result.output if jr.result else []):
                if any(k in ln for k in ("cmd:", "ps:", "bash:", "shell")):
                    print(f"     {jn} | {ln.rstrip()}")
    w = results["win"]
    return 0 if (w.ok and results["linux"].failed and "cmd" in results["linux"].error) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))