#!/usr/bin/env python3
"""Proof: write bash / powershell / python / node scripts in Python triple-quoted strings and send
them VERBATIM - no shell escaping, no quote juggling. Each is a whole script FILE on the runner.

The scripts below are deliberately nasty: $VARS, "$(cmd)", single+double quotes, backslashes,
backticks, embedded newlines. If any of this had to pass through a shell command line it would need
layers of escaping; here it is just the literal text between the triple quotes.
"""
import asyncio
import sys

from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job

BASH = r'''
set -euo pipefail
NAME="world with spaces"
echo "bash: hello $NAME / home=$HOME / user=$(whoami)"
echo 'single quotes stay literal: $HOME $(whoami) `backtick`'
cat <<'EOF'
heredoc lines are literal: $HOME  $(whoami)  "quoted"  \back\slash
EOF
printf 'tricky \\ backslash and "double" and '\''single'\''\n'
'''

PS = r'''
$name = "world with spaces"
Write-Output "ps: hello $name"
Write-Output "env USERPROFILE=$env:USERPROFILE"
Write-Output 'single quotes literal: $name $(Get-Date)'
Write-Output "double quotes expand: $(1 + 1)"
Write-Output "path C:\Users\some\dir\file.txt"
Write-Output "backtick-escaped quote: `"inside`""
'''

PY = r'''
import os, sys
name = "world with spaces"
print(f"python: hello {name} / {os.name}")
print("literal: $HOME $(whoami) \"quoted\" back\\slash")
'''

JS = r'''
const name = "world with spaces";
console.log(`node: hello ${name}`);
console.log('literal: $HOME $(whoami) "quoted" back\\slash');
'''


def task(name, os_name):
    return Task(name, os=os_name, jobs=(
        Job("shell", kind="shell", shell=BASH),
        Job("py", kind="python", code=PY),
        Job("js", kind="node", code=JS),
        Job("ps", kind="powershell", code=PS),
    ))


async def main() -> int:
    plan = Plan().add(task("linux", "ubuntu-latest")).add(task("win", "windows-latest")) \
                 .add(task("mac", "macos-latest"))
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=45)
    ok = True
    for name, tr in results.items():
        js = ", ".join("%s=%s" % (n, "ok" if j.ok else "FAIL") for n, j in tr.jobs.items())
        print("  %-6s ok=%s [%s]" % (name, tr.ok, js))
        for jn, jr in tr.jobs.items():
            out = jr.result.output if jr.result else []
            for ln in out:
                if any(t in ln for t in ("bash:", "ps:", "python:", "node:", "literal:", "heredoc", "single quotes", "tricky", "path C", "backtick")):
                    print("     %s | %s" % (jn, ln.rstrip()))
            if not jr.ok and jr.error:
                print("     %s ERR: %s" % (jn, jr.error[:200]))
        ok = ok and tr.ok
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))