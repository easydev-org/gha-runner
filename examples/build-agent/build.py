#!/usr/bin/env python3
"""Build the ghactrl agent NATIVELY on this runner, then declare the binary as an artifact.

This is the whole "matrix replacement": there is no matrix. This one Python script runs on each child
runner (started by the runners repo), builds the agent for THIS machine's OS/arch with the local
toolchain, and prints `artifact: <path>` so the orchestrator pulls the binary back over the agent
(agentkit streamed file transfer). Nothing here uses a GitHub artifact or a release.
"""
import os
import platform
import subprocess
import sys

# The ghactrl source to build. The child checks out easydev-org/ghactrl into ./ghactrl; fall back to
# GHACTRL_SRC, then to the current directory.
def _src():
    for cand in (os.environ.get("GHACTRL_SRC"),
                 os.path.join(os.environ.get("GITHUB_WORKSPACE", ""), "ghactrl"),
                 "ghactrl", "."):
        if cand and os.path.isdir(os.path.join(cand, "cmd", "agent")):
            return cand
    return "."

SRC = _src()
OUT_DIR = os.environ.get("OUT_DIR", os.path.join(os.getcwd(), "out"))


def goos_goarch() -> tuple[str, str]:
    """The target of THIS runner: we build for the machine we are on (native build = what matrix would
    do, but decided at runtime)."""
    goos = {"Linux": "linux", "Darwin": "darwin", "Windows": "windows"}.get(
        platform.system(), platform.system().lower()
    )
    m = platform.machine().lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(m, m)
    return goos, arch


def run(cmd, **kw):
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, **kw)


def main() -> int:
    goos, goarch = goos_goarch()
    os.makedirs(OUT_DIR, exist_ok=True)
    ext = ".exe" if goos == "windows" else ""
    out = os.path.join(OUT_DIR, f"ghactrl-agent-{goos}-{goarch}{ext}")

    print(f"host={platform.platform()} -> target {goos}/{goarch}", flush=True)
    env = dict(os.environ, CGO_ENABLED="0", GOOS=goos, GOARCH=goarch)
    # A native build of the agent (static, no libc).
    run(["go", "build", "-trimpath", "-ldflags", "-s -w", "-o", out, "./cmd/agent"],
        cwd=SRC, env=env)

    size = os.path.getsize(out)
    print(f"built {out} ({size} bytes)", flush=True)
    # Declare it for the orchestrator to collect over the agent.
    print(f"artifact: {out}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
