#!/usr/bin/env python3
"""Async orchestration with a WORKSPACE and Docker Compose.

Shows the three things the SDK now does:
  1. native async  - AsyncOrchestrator + asyncio.gather, no threads in your code;
  2. a whole folder - Workspace.from_dir(...) sends run scripts, compose.yaml, docker files, data;
  3. docker / registries - docker_compose_up runs compose on the runner; pull_image pulls from ghcr.

Run this where orchd is running (it prints GHA_CONTROL=...). Adjust TARGETS and the workspace path.
"""
import asyncio

from gharunner import AsyncOrchestrator, Workspace

TARGETS = ["ubuntu-latest"]           # add "windows-latest", "macos-latest" as needed
WORKSPACE = "examples/docker-ws"      # a folder with run.sh + compose.yaml + docker/*


async def one(o: AsyncOrchestrator, target: str, ws: Workspace):
    c = await o.spawn(target)
    await c.wait_ready()
    # 1. put the whole folder on the runner under "ws/"
    n = await c.put_workspace(ws, dest="ws")
    print(f"[{target}] uploaded {n} files")
    # 2. pull a public image (demonstrates the registry helper; a real ghcr image needs login)
    pull = await c.pull_image("alpine:3.20")
    print(f"[{target}] pull_image exit={pull.exit}")
    # 3. bring the compose environment up on the runner
    up = await c.docker_compose_up("ws", build=True, detach=True)
    print(f"[{target}] compose up exit={up.exit}")
    # 4. run the workspace script (it declares artifacts with 'artifact: <path>')
    res = await c.run(shell="sh run.sh", cwd="ws", timeout=1200)
    print(f"[{target}] run exit={res.exit} results={res.results}")
    for a in res.artifacts:
        print(f"[{target}] artifact {a.local} {a.bytes}B {a.sha256[:12]}")
    # 5. finish cleanly (agent exits 0 -> the runner's job ends SUCCESS, not cancelled)
    try:
        await c.finish()
    except Exception as e:
        print(f"[{target}] finish: {e}")
    return res.ok


async def main() -> int:
    async with AsyncOrchestrator.from_env() as o:
        ws = Workspace.from_dir(WORKSPACE)
        results = await asyncio.gather(*[one(o, t, ws) for t in TARGETS])
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
