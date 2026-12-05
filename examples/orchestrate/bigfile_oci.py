#!/usr/bin/env python3
"""Large-file path over ghcr (OCI/ORAS): child A makes a big file and pushes it; child B pulls it.

The relay is NOT used for the payload. Each child logs into ghcr with the workflow token, then:
  - A:  head -c 64MB /dev/urandom > blob.bin ; oras push ghcr.io/<repo>/gharunner-demo:<tag> blob.bin
       prints 'uploaded: <ref>' (orch records the URI, never pulls the bytes)
  - B:  oras pull <ref> into a dir; sha256sum must equal A's

Requires: the token has packages:write; both children logged into ghcr.io. Run where orchd is running.
"""
import asyncio
import hashlib
import os

from gharunner import AsyncOrchestrator

SIZE = "67108864"                      # 64 MiB


async def main() -> int:
    owner = os.environ["GITHUB_REPOSITORY"].split("/")[0].lower()   # ghcr owner must be lowercase
    tok = os.environ["GITHUB_TOKEN"]
    ref = f"ghcr.io/{owner}/gharunner-demo:big-{os.environ.get('GITHUB_RUN_ID','0')}"

    async with AsyncOrchestrator.from_env() as o:
        a, b = await asyncio.gather(o.spawn("ubuntu-latest"), o.spawn("ubuntu-latest"))
        await asyncio.gather(a.wait_ready(), b.wait_ready())

        login = f'echo {tok!r} | oras login ghcr.io -u x-access-token --password-stdin'
        # A: make 64MiB, push it, report sha
        res_a = await a.run(
            shell=f"{login} && mkdir -p w && head -c {SIZE} /dev/urandom > w/blob.bin && "
                  f"sha256sum w/blob.bin | cut -d' ' -f1 > w/a.sha && cat w/a.sha && "
                  f"oras push {ref} w/blob.bin && echo 'uploaded: {ref}'",
            timeout=900, env={"GH_TOKEN": tok})
        print("A exit", res_a.exit, "uploaded", res_a.uploaded)
        want = next((ln.strip() for ln in res_a.output if len(ln.strip()) == 64 and
                     all(c in "0123456789abcdef" for c in ln.strip())), "")
        print("A sha256", want)
        if not res_a.ok or not res_a.uploaded or not want:
            await o.cancel_all()
            return 1

        # B: pull it, hash it, compare
        res_b = await b.run(
            shell=f"{login} && mkdir -p in && cd in && oras pull {ref} && "
                  f"sha256sum blob.bin | cut -d' ' -f1",
            timeout=900)
        got = next((ln.strip() for ln in res_b.output if len(ln.strip()) == 64 and
                    all(c in "0123456789abcdef" for c in ln.strip())), "")
        print("B exit", res_b.exit, "sha256", got)
        await o.cancel_all()
        print("MATCH" if got and got == want else "MISMATCH")
        return 0 if got == want else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
