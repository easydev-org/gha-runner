"""Self-contained tests for the Job/Task/Plan model (run: python -m gharunner.test_plan)."""
import asyncio
from gharunner import JobResult
from gharunner.plan import Plan, Task, Job, Scheduler


class FakeChild:
    def __init__(self, os, jobname):
        self.os, self.jobname, self.target = os, jobname, os
        self.log = []          # records (method, args) to prove dispatch
    async def wait_ready(self, timeout=300): return self
    async def put_workspace(self, ws, dest=""): return len(ws)
    async def run(self, **kw):
        await asyncio.sleep(0.01); self.log.append(("run", kw)); return JobResult(exit=0, results=["ok"])
    async def docker_compose_up(self, d, **kw): self.log.append(("compose_up", d)); return JobResult(exit=0)
    async def docker_compose_down(self, d, **kw): self.log.append(("compose_down", d)); return JobResult(exit=0)
    async def pull_image(self, img, **kw): self.log.append(("image", img)); return JobResult(exit=0)
    async def download(self, url, dest, **kw): self.log.append(("download", url, dest)); return JobResult(exit=0)
    async def pull_oci(self, ref, dest, **kw): self.log.append(("pull_oci", ref)); return JobResult(exit=0)
    async def push_oci(self, path, ref, **kw): self.log.append(("push_oci", ref)); return JobResult(exit=0)
    async def push_release(self, path, tag, **kw): self.log.append(("push_release", tag)); return JobResult(exit=0)
    async def pull_release(self, repo, tag, name, dest, **kw): self.log.append(("pull_release", tag)); return JobResult(exit=0)
    async def finish(self): pass
    async def cancel(self): pass


class FakeOrch:
    def __init__(self): self.n = 0; self.spawned = []; self.children = []
    async def spawn(self, os):
        self.n += 1; name = f"r{self.n}"; self.spawned.append((os, name))
        c = FakeChild(os, name); self.children.append(c); return c


def test_task_requires_jobs():
    try:
        Task("empty", os="x")
        assert False, "Task with no jobs should raise"
    except ValueError as e:
        assert "at least one Job" in str(e)


def test_job_kinds_validate():
    Job("a", kind="shell", shell="x").validate()
    Job("b", kind="script", script="print(1)").validate()
    Job("c", kind="compose", dir="ci").validate()
    Job("d", kind="image", image="alpine:3.20").validate()
    Job("e", kind="download", url="http://x", dest="f").validate()
    Job("f", kind="write", path="p", content="hi").validate()
    Job("g", kind="pull_oci", ref="ghcr.io/a/b:t", dest="in").validate()
    for bad in [Job("x", kind="nope"), Job("s", kind="shell"), Job("i", kind="image")]:
        try: bad.validate(); assert False, bad
        except ValueError: pass


def test_job_levels_within_task():
    t = Task("t", os="x", jobs=(
        Job("a", shell="a"),
        Job("b", shell="b"),
        Job("c", shell="c", needs=("a",)),
        Job("d", shell="d", needs=("a", "b")),
    ))
    assert t.job_levels() == [["a", "b"], ["c", "d"]]


async def test_dispatch_all_kinds():
    o = FakeOrch()
    t = Task("t", os="ubuntu-latest", jobs=(
        Job("sh", kind="shell", shell="echo hi"),
        Job("sc", kind="script", script="print(1)"),
        Job("img", kind="image", image="alpine:3.20"),
        Job("pkg", kind="compose", dir="ci"),
        Job("dl", kind="download", url="http://x/f", dest="in/f"),
        Job("wr", kind="write", path="ci/a.txt", content="x"),
        Job("po", kind="pull_oci", ref="ghcr.io/a/b:t", dest="in"),
    ))
    p = Plan().add(t)
    s = Scheduler(o, max_per_os=8)
    res = await s.run(p)
    assert res["t"].ok, res["t"]
    kinds = {m for m, *_ in o.children[0].log}
    for k in ("compose_up", "image", "download", "pull_oci", "run"):
        assert k in kinds, (k, kinds)


async def test_task_dag_and_reuse():
    o = FakeOrch()
    p = (Plan()
         .add(Task("build", os="ubuntu-latest", jobs=(Job("b", shell="b"),)))
         .add(Task("test",  os="ubuntu-latest", needs=("build",), jobs=(Job("t", shell="t"),)))
         .add(Task("pkg",   os="ubuntu-latest", needs=("test",), jobs=(Job("p", shell="p"),))))
    s = Scheduler(o)
    res = await s.run(p)
    assert all(r.ok for r in res.values())
    assert p.levels() == [["build"], ["test"], ["pkg"]]
    # a SEQUENTIAL chain on the same OS reuses ONE runner
    assert len(o.spawned) == 1, o.spawned


def main():
    test_task_requires_jobs()
    test_job_kinds_validate()
    test_job_levels_within_task()
    asyncio.run(test_dispatch_all_kinds())
    asyncio.run(test_task_dag_and_reuse())
    print("plan tests OK")


if __name__ == "__main__":
    main()
