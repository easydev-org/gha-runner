#!/usr/bin/env python3
"""Large-file path over ghcr WITHOUT oras: child A pushes a big blob with the pure-python OCI client;
child B pulls it with retries; sha256 must match.

The gharunner package (sdk/) and httpx are what do the work - no oras binary. Each child:
  1. pip install httpx (once),
  2. python -m gharunner.oci push|pull  (OCI Distribution API over httpx, with retries + digest check).

The relay never sees the payload; A prints 'uploaded: <ref>' and the orchestrator records it.
"""
import asyncio
import os

from gharunner import AsyncOrchestrator, Workspace

SIZE = "67108864"   # 64 MiB


async def main() -> int:
    owner = os.environ["GITHUB_REPOSITORY"].split("/")[0].lower()
    tok = os.environ["GITHUB_TOKEN"]
    ref = f"ghcr.io/{owner}/gharunner-demo:big-{os.environ.get('GITHUB_RUN_ID','0')}"

    async with AsyncOrchestrator.from_env() as o:
        a, b = await asyncio.gather(o.spawn("ubuntu-latest"), o.spawn("ubuntu-latest"))
        await asyncio.gather(a.wait_ready(), b.wait_ready())

        async def prep(c):
            r = await c.run(shell="python3 -m pip install --quiet httpx && echo ready", timeout=300)
            print(f"[{c.target}] prep exit={r.exit}")
            return r.ok
        if not all(await asyncio.gather(prep(a), prep(b))):
            print("httpx install failed"); await o.cancel_all(); return 1

        # A: make 64 MiB, push with the pure-python OCI client (PYTHONPATH=sdk), report sha
        res_a = await a.run(
            shell=f"set -e; mkdir -p w; head -c {SIZE} /dev/urandom > w/blob.bin; "
                  f"export PYTHONPATH=$PWD/sdk GH_TOKEN={tok!r}; "
                  f"python3 -m gharunner.oci push {ref} w/blob.bin; "
                  f"sha256sum w/blob.bin | cut -d' ' -f1",
            timeout=1200)
        want = next((ln.strip() for ln in res_a.output if len(ln.strip()) == 64 and
                     all(c in "0123456789abcdef" for c in ln.strip())), "")
        print("A exit", res_a.exit, "sha", want)
        if not res_a.ok or not want:
            await o.cancel_all(); return 1

        # B: pull with retries (+ digest verify inside the client), report sha
        res_b = await b.run(
            shell=f"set -e; mkdir -p in; export PYTHONPATH=$PWD/sdk GH_TOKEN={tok!r}; "
                  f"python3 -m gharunner.oci pull {ref} in --expect-sha256 {want}; "
                  f"sha256sum in/blob.bin | cut -d' ' -f1",
            timeout=1200)
        got = next((ln.strip() for ln in res_b.output if len(ln.strip()) == 64 and
                    all(c in "0123456789abcdef" for c in ln.strip())), "")
        print("B exit", res_b.exit, "sha", got)
        await o.cancel_all()
        print("MATCH" if got and got == want else "MISMATCH")
        return 0 if got == want else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
