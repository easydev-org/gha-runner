#!/usr/bin/env python3
"""Minimal proof: one child does one trivial job, is FINISHED (agent exits 0), so its GitHub run ends
SUCCESS (not cancelled), and the orchestrator itself exits 0."""
import asyncio
from gharunner import AsyncOrchestrator

async def main() -> int:
    async with AsyncOrchestrator.from_env() as o:
        c = await o.spawn("ubuntu-latest")
        await c.wait_ready(timeout=300)
        res = await c.run(shell="echo hello; echo RESULT: ok", timeout=120)
        print("run exit", res.exit, res.results)
        await c.finish()
        print("finished", c.jobname)
    return 0 if res.ok else 1

if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
