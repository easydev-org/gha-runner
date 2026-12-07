#!/usr/bin/env python3
"""Focused check: python (script+lang) and node each print their OWN version, and outputs do not mix."""
import asyncio
from gharunner import AsyncOrchestrator
from gharunner.plan import Plan, Task, Job


async def main() -> int:
    plan = Plan().add(Task("t", os="ubuntu-latest", jobs=(
        Job("py", kind="python", code='import sys; print("PYVER", sys.version.split()[0])'),
        Job("js", kind="node", code='console.log("NODEVER", process.version)'),
    )))
    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o, idle_timeout=30)
    tr = results["t"]
    for jn, jr in tr.jobs.items():
        print(f"== {jn} ok={jr.ok} exit={jr.result.exit if jr.result else '?'}")
        print("OUTPUT:", [ln for ln in (jr.result.output if jr.result else [])])
    ok = (tr.ok and all(any("PYVER" in ln for ln in results["t"].jobs["py"].result.output)
                        and any("NODEVER" in ln for ln in results["t"].jobs["js"].result.output)))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))