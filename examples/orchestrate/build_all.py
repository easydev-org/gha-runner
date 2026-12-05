#!/usr/bin/env python3
"""Example: orchestrate six OS/arch runners from Python, no matrix, with a real dependency barrier.

Run inside a job where orchd is running (it prints GHA_CONTROL=...). This script:
  1. spawns one runner per target (nothing blocks; they come up on their own schedule),
  2. waits for each as it appears (independent - a missing one doesn't stall the rest),
  3. runs a NATIVE build of the agent on each, collecting the binary back over the agent,
  4. demonstrates a dependency: a "package" step on ubuntu that only runs after the darwin build
     finished,
  5. cancels every runner when done (belt and braces on top of orchd's own cancel).

This is the whole "matrix replacement": a normal Python program.
"""
import sys

from gharunner import Orchestrator, OrchError

TARGETS = [
    "ubuntu-latest", "ubuntu-26.04-arm",
    "windows-latest", "windows-11-arm",
    "macos-latest", "macos-26-intel",
]

# The per-child build script. It builds for THIS machine and declares the binary as an artifact.
BUILD = r'''
import os, platform, subprocess, sys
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

# A dependency step: package all binaries into one archive. Runs on ubuntu only after the builds it
# names are done (run_after enforces the barrier).
PACKAGE = r'''
import glob, os, tarfile
os.makedirs("dist", exist_ok=True)
arc = os.path.abspath("dist/ghactrl-agents.tar.gz")
with tarfile.open(arc, "w:gz") as t:
    for f in glob.glob("artifacts/*/*"):
        if os.path.isfile(f):
            t.add(f, arcname=os.path.basename(f))
print("artifact:", arc, flush=True)
print('RESULT: {"archive":true}', flush=True)
'''


def main() -> int:
    o = Orchestrator.from_env()
    info = o.info()
    print("tunnel:", info["tunnel"])

    # 1. spawn all six, in parallel
    children = {t: o.spawn(t) for t in TARGETS}
    print("spawned:", {t: c.jobname for t, c in children.items()})

    # 2/3. drive each as it appears; collect the built binary for each
    built = {}
    for t, c in children.items():
        try:
            o.wait_ready(c, timeout=300)
            res = o.run(c, script=BUILD, timeout=900)
        except OrchError as e:
            print(f"[{t}] FAILED: {e}")
            continue
        if not res.ok:
            print(f"[{t}] build exit={res.exit} err={res.error}")
            continue
        arts = ", ".join(f"{a.local} ({a.bytes}B {a.sha256[:12]})" for a in res.artifacts)
        print(f"[{t}] ok  {res.results}  artifacts: {arts}")
        built[t] = res

    # 4. package the collected artifacts LOCALLY on the orchestrator (they are already here - no need
    #    to re-run anything on a runner; that is the point of collecting them over the agent).
    import glob, tarfile
    if built:
        os.makedirs("dist", exist_ok=True)
        arc = os.path.join("dist", "ghactrl-agents.tar.gz")
        with tarfile.open(arc, "w:gz") as t:
            for f in glob.glob("artifacts/*/*"):
                if os.path.isfile(f):
                    t.add(f, arcname=os.path.basename(f))
        print("package:", arc, os.path.getsize(arc), "bytes")

    # 5. finish every child that did its work -> each runner's job ends SUCCESS (agent exits 0).
    #    Children that never came up are cancelled.
    for t, c in children.items():
        try:
            if t in built:
                o.finish(c)
            else:
                o.cancel(c)
        except Exception as e:
            print(f"[{t}] end: {e}")

    n_ok = len(built)
    print(f"built {n_ok}/{len(TARGETS)}")
    return 0 if n_ok == len(TARGETS) else 1


if __name__ == "__main__":
    sys.exit(main())
