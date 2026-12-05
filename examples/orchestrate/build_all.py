#!/usr/bin/env python3
"""Example: build the agent on six OS/arch runners IN PARALLEL from Python - no matrix.

This is the whole "matrix replacement": a normal async Python program. All six children are spawned,
then waited, built, collected and finished CONCURRENTLY with asyncio.gather - a slow child does not
hold up the others, and one that never comes up does not stall the rest.

Run where orchd is running (it prints GHA_CONTROL=...).
"""
import asyncio
import glob
import os
import tarfile

from gharunner import AsyncOrchestrator, OrchError

TARGETS = [
    "ubuntu-latest", "ubuntu-26.04-arm",
    "windows-latest", "windows-11-arm",
    "macos-latest", "macos-26-intel",
]

# Build for THIS machine and declare the binary as a small artifact (pulled back over the relay).
BUILD = r'''
import os, platform, subprocess
def target():
    goos = {"Linux":"linux","Darwin":"darwin","Windows":"windows"}.get(platform.system(), platform.system().lower())
    m = platform.machine().lower()
    arch = {"x86_64":"amd64","amd64":"amd64","aarch64":"arm64","arm64":"arm64"}.get(m, m)
    return goos, arch
goos, goarch = target()
os.makedirs("out", exist_ok=True)
ext = ".exe" if goos == "windows" else ""
out = os.path.abspath(os.path.join("out", f"ghactrl-agent-{goos}-{goarch}{ext}"))
subprocess.run(["go","build","-trimpath","-ldflags","-s -w","-o",out,"./cmd/agent"],
               cwd="ghactrl", check=True, env=dict(os.environ, CGO_ENABLED="0"))
print(f"built {out}", flush=True)
print("artifact:", out, flush=True)
print(f'RESULT: {{"os":"{goos}","arch":"{goarch}","size":{os.path.getsize(out)}}}', flush=True)
'''


async def one(o: AsyncOrchestrator, t: str) -> tuple[str, object]:
    try:
        c = await o.spawn(t)
        await c.wait_ready(timeout=300)
        res = await c.run(script=BUILD, timeout=900)
    except OrchError as e:
        print(f"[{t}] FAILED: {e}")
        return t, None
    if not res.ok:
        print(f"[{t}] build exit={res.exit} err={res.error}")
        await c.cancel()
        return t, None
    arts = ", ".join(f"{a.local} ({a.bytes}B {a.sha256[:12]})" for a in res.artifacts)
    print(f"[{t}] ok  {res.results}  artifacts: {arts}")
    await c.finish()          # run its job ends SUCCESS (agent exits 0)
    return t, res


async def main() -> int:
    async with AsyncOrchestrator.from_env() as o:
        # EVERYTHING in parallel: spawn, wait, build, collect, finish - one independent task per target.
        results = await asyncio.gather(*[one(o, t) for t in TARGETS])
        built = {t: r for t, r in results if r is not None}

        # package the collected artifacts locally on the orchestrator
        if built:
            os.makedirs("dist", exist_ok=True)
            arc = os.path.join("dist", "ghactrl-agents.tar.gz")
            with tarfile.open(arc, "w:gz") as tar:
                for f in glob.glob("artifacts/*/*"):
                    if os.path.isfile(f):
                        tar.add(f, arcname=os.path.basename(f))
            print("package:", arc, os.path.getsize(arc), "bytes")

    print(f"built {len(built)}/{len(TARGETS)}")
    return 0 if len(built) == len(TARGETS) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
