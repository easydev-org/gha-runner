#!/usr/bin/env python3
"""Distributed compile of musl libc across several GitHub runners - no matrix, all via our system.

This is a workload a single free runner struggles with turned into a real fan-out:

  phase 1 (builder):  clone musl, ./configure, generate headers; upload the prepared tree to ghcr.
  phase 2 (workers):  each worker pulls the tree, compiles ITS SHARD of the ~1339 obj/**/*.o targets
                      (make <its targets>), and pushes the produced .o files to ghcr as a shard.
  phase 3 (builder):  pulls every shard, drops the .o files into obj/, runs make to archive+link,
                      then compiles+links a hello.c against the assembled libc and runs it.

The relay only carries control + small artifacts; the source tree and the .o shards go through ghcr
(OCI), which is the correct path for bulk data.

Prereqs on every child (the console-child action already checks out the repo): python3 + httpx + go are
present; we only need `make`, `gcc`, `ar` (standard on ubuntu runners) and our OCI client (in the SDK).
"""
import asyncio
import os
import shlex
import textwrap

from gharunner import AsyncOrchestrator, Workspace

MUSL_URL = "https://musl.libc.org/releases/musl-1.2.5.tar.gz"
SHARDS = 4                      # number of worker runners
WORK = "muslwork"


def shard_script(shard_index: int, total: int) -> str:
    """Runs on a worker: configure, take my 1/N of the obj list, build them, tar my .o files."""
    py = (
        "import os\n"
        "objs=[l.strip() for l in open('../objs.txt') if l.strip()]\n"
        "n=int(os.environ['SHARD_TOTAL']); i=int(os.environ['SHARD_INDEX'])\n"
        "mine=[o for k,o in enumerate(objs) if k % n == i]\n"
        "open('../mine.txt','w').write('\\n'.join(mine))\n"
        "print('shard %d/%d: %d objects' % (i,n,len(mine)))\n"
    )
    return (
        "set -eu\n"
        f"cd {WORK}/musl\n"
        f"SHARD_INDEX={shard_index} SHARD_TOTAL={total} python3 -c {shlex.quote(py)}\n"
        "make -j$(nproc) $(cat ../mine.txt) >../build.log 2>&1 || { tail -40 ../build.log; exit 1; }\n"
        f"tar czf ../shard-{shard_index}.tgz $(cat ../mine.txt)\n"
        f"ls -l ../shard-{shard_index}.tgz\n"
    )


async def main() -> int:
    owner = os.environ["GITHUB_REPOSITORY"].split("/")[0].lower()
    tok = os.environ["GITHUB_TOKEN"]
    tag = os.environ.get("GITHUB_RUN_ID", "0")
    src_ref = f"ghcr.io/{owner}/musl-src:d-{tag}"
    shard_base = f"ghcr.io/{owner}/musl-shard:d-{tag}"
    shard_ref = lambda i: f"{shard_base}-{i}"
    out_ref = f"ghcr.io/{owner}/musl-lib:d-{tag}"

    async with AsyncOrchestrator.from_env() as o:
        # reserve the builder + workers
        builder = await o.spawn("ubuntu-latest")
        workers = await asyncio.gather(*[o.spawn("ubuntu-latest") for _ in range(SHARDS)])
        await asyncio.gather(builder.wait_ready(), *[w.wait_ready() for w in workers])

        async def prep(c):
            # gcc/make/ar are already on ubuntu runners; we only need the OCI client's dependency.
            r = await c.run(shell="python3 -m pip install --quiet httpx && gcc --version >/dev/null && make --version >/dev/null", timeout=300)
            return r.ok
        await asyncio.gather(prep(builder), *[prep(w) for w in workers])

        # ---- phase 1: builder prepares musl + headers, uploads the tree ----
        r = await builder.run(shell=textwrap.dedent(f'''
            set -eu
            mkdir -p {WORK}; cd {WORK}
            [ -d musl ] || {{ curl -fsSL -o musl.tgz {MUSL_URL}; tar xzf musl.tgz; mv musl-1.2.5 musl; }}
            cd musl
            ./configure >/dev/null
            make obj/include/bits/alltypes.h >/dev/null 2>&1
            make -f /tmp/objlist.mk printlib >/dev/null 2>&1 || true
            # emit the shardable object list next to the tree
            python3 - <<'PY'
            import subprocess, re, os
            # ask make for LIBC_OBJS by including the Makefile
            open('/tmp/objlist.mk','w').write('include Makefile\\nprintlib:\\n\\t@echo $(LIBC_OBJS)\\n')
            out = subprocess.run(['make','-f','/tmp/objlist.mk','printlib'], capture_output=True, text=True).stdout
            objs = sorted(set(o for o in out.split() if o.endswith('.o')))
            open('../objs.txt','w').write("\\n".join(objs))
            print("objects:", len(objs))
            PY
            cd ..
            tar czf ../musl-src.tgz musl objs.txt
            ls -l ../musl-src.tgz
            export PYTHONPATH="$GITHUB_WORKSPACE/sdk" GH_TOKEN={tok!r}
            python3 -m gharunner.oci push {src_ref} ../musl-src.tgz
        '''), timeout=900)
        print("[builder] prepare+push src:", r.exit, r.uploaded if hasattr(r,'uploaded') else "")
        if not r.ok:
            print(r.text[-2000:]); await o.cancel_all(); return 1

        # ---- phase 2: workers compile their shards, push objects ----
        async def worker(i, w):
            await asyncio.sleep(i * 3)  # stagger so the ghcr package is created by the first push
            pull = await w.run(shell=textwrap.dedent(f'''
                set -eu
                mkdir -p {WORK}; cd {WORK}
                export PYTHONPATH="$GITHUB_WORKSPACE/sdk" GH_TOKEN={tok!r}
                mkdir -p src && (cd src && python3 -m gharunner.oci pull {src_ref} .)
                tar xzf src/musl-src.tgz
                cd musl
                ./configure >/dev/null
                make obj/include/bits/alltypes.h >/dev/null 2>&1
            '''), timeout=600)
            if not pull.ok:
                print(f"[worker {i}] pull/config failed", pull.text[-800:]); return False
            build = await w.run(shell=shard_script(i, SHARDS), timeout=1500)
            print(f"[worker {i}] shard build exit={build.exit}")
            if not build.ok:
                print(build.text[-800:]); return False
            push = await w.run(shell=textwrap.dedent(f'''
                set -eu
                export PYTHONPATH="$GITHUB_WORKSPACE/sdk" GH_TOKEN={tok!r}
                cd {WORK}
                python3 -m gharunner.oci push {shard_ref(i)} shard-{i}.tgz
            '''), timeout=600)
            print(f"[worker {i}] push shard exit={push.exit}")
            if not push.ok:
                print(f"[worker {i}] push output:\n" + push.text[-800:])
            return push.ok

        ok = await asyncio.gather(*[worker(i, w) for i, w in enumerate(workers)])
        if not all(ok):
            print("a worker failed; aborting"); await o.cancel_all(); return 1

        # ---- phase 3: builder assembles all shards, links a program, uploads the libc ----
        r = await builder.run(shell=textwrap.dedent(f'''
            set -eu
            cd {WORK}/musl
            export PYTHONPATH="$GITHUB_WORKSPACE/sdk" GH_TOKEN={tok!r}
            for i in $(seq 0 {SHARDS-1}); do
              rm -rf ../sh$i; mkdir -p ../sh$i
              (cd ../sh$i && python3 -m gharunner.oci pull {shard_base}-$i .)
            done
            # gather every shard tarball into obj/
            for i in $(seq 0 {SHARDS-1}); do tar xzf ../sh$i/shard-$i.tgz -C . ; done
            echo "objects after assemble: $(find obj -name '*.o' | wc -l)"
            make -j$(nproc) >../final.log 2>&1 || {{ tail -40 ../final.log; exit 1; }}
            # prove it is a real, working libc: link + run a static program
            cat > hello.c <<'EOF2'
            #include <stdio.h>
            int main(){{ printf("musl-distributed-ok\\n"); return 0; }}
            EOF2
            gcc -nostdinc -isystem include -isystem obj/include -isystem arch/x86_64 -isystem arch/generic \
                -static -o hello hello.c lib/libc.a
            ./hello > runout.txt
            echo "RAN: $(cat runout.txt)"
            tar czf ../musl-lib.tgz lib/libc.a lib/libc.so hello runout.txt
            python3 -m gharunner.oci push {out_ref} ../musl-lib.tgz
        '''), timeout=900)
        print("[builder] assemble+link+run+push:", r.exit)
        for ln in r.text.splitlines():
            if "RAN:" in ln or "objects after" in ln or "uploaded" in ln:
                print("  ", ln.strip())
        await asyncio.gather(*[w.finish() for w in workers], builder.finish())
        return 0 if r.ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
