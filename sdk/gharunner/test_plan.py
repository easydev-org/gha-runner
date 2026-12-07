"""Self-contained tests for Job/Task/Plan (run: python -m gharunner.test_plan)."""
import asyncio
from gharunner import JobResult
from gharunner.plan import Plan, Task, Job, Scheduler


class FakeChild:
    def __init__(self, os, jobname):
        self.os, self.jobname, self.target = os, jobname, os
        self.log = []
    async def wait_ready(self, timeout=300): return self
    async def put_workspace(self, ws, dest=""): self.log.append(("put_workspace", dest)); return len(ws)
    async def run(self, **kw):
        await asyncio.sleep(0.005); self.log.append(("run", kw.get("shell") or kw.get("script") or ""))
        return JobResult(exit=0, output=["x"], results=["ok"])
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
    try: Task("empty"); assert False
    except ValueError as e: assert "at least one Job" in str(e)


def test_language_kinds_validate():
    Job("p1", kind="python", code="print(1)").validate()
    Job("p2", kind="python", file="ci/a.py").validate()
    Job("p3", kind="python", file="ci/a.py", func="f").validate()
    Job("p4", kind="python", call="pkg.mod:f").validate()
    Job("n1", kind="node", code="console.log(1)").validate()
    Job("n2", kind="node", file="ci/a.js").validate()
    Job("i1", kind="pip", packages=("requests",)).validate()
    Job("i2", kind="pip", requirements="ci/req.txt").validate()
    for bad in [Job("x", kind="python"), Job("y", kind="node"),
                Job("z", kind="pip"), Job("w", kind="python", func="f")]:
        try: bad.validate(); assert False, bad
        except ValueError: pass


def test_job_validate_kinds():
    Job("s", kind="shell", shell="x").validate()
    Job("c", kind="script", script="print(1)").validate()
    Job("d", kind="docker", action="up", dir="ci").validate()
    Job("p", kind="docker", action="pull", image="alpine:3.20").validate()
    Job("r", kind="docker", action="run", image="alpine", command="echo hi").validate()
    Job("f", kind="file", action="get", src="http://x/f", dst="in/f").validate()
    Job("w", kind="file", action="put", content="hi", dst="ghcr.io/a/b:t").validate()
    Job("u", kind="release", action="upload", src="out/x.zip", tag="ci-1").validate()
    for bad in [Job("x"), Job("d", kind="docker", action="up"),
                Job("f", kind="file", action="get"), Job("u", kind="release", action="upload")]:
        try: bad.validate(); assert False, bad
        except ValueError: pass


def test_job_levels():
    t = Task("t", jobs=(Job("a", shell="a"), Job("b", shell="b"),
                        Job("c", shell="c", needs=("a",)), Job("d", shell="d", needs=("a", "b"))))
    assert t.job_levels() == [["a", "b"], ["c", "d"]]


async def test_dispatch_docker_and_file():
    o = FakeOrch()
    t = Task("t", jobs=(
        Job("up", kind="docker", action="up", dir="ci"),
        Job("pull", kind="docker", action="pull", image="alpine:3.20"),
        Job("get", kind="file", action="get", src="https://x/f.tgz", dst="in/f.tgz"),
        Job("write", kind="file", action="put", content="hello", dst="ci/a.txt"),
        Job("oci", kind="file", action="get", src="ghcr.io/a/b:t", dst="in"),
        Job("rel", kind="release", action="upload", src="out.zip", tag="ci-1"),
    ))
    s = Scheduler(o)
    res = await s.run(Plan().add(t))
    assert res["t"].ok, res["t"]
    log = o.children[0].log
    kinds = [e[0] for e in log]
    assert "compose_up" in kinds and "image" in kinds and "download" in kinds
    assert "push_release" in kinds
    # inline write goes through `run` (base64)
    assert any(e[0] == "run" and "base64 -d" in (e[1] if len(e) > 1 else "") for e in log)


async def test_task_upload_and_download():
    o = FakeOrch()
    t = Task("t", upload={"a.txt": "hi", "b.sh": "echo x"},
             download=("out/result.txt",),
             jobs=(Job("go", shell="cat a.txt"),))
    # fake the read-back (base64 of "result")
    orig = FakeChild.run
    async def run(self, **kw):
        if kw.get("shell", "").startswith("base64 -w0"):
            self.log.append(("run", "base64"))
            return JobResult(exit=0, output=["cmVzdWx0"])
        return await orig(self, **kw)
    FakeChild.run = run
    try:
        s = Scheduler(o, collect_dir="/tmp/ghacollect")
        res = await s.run(Plan().add(t))
    finally:
        FakeChild.run = orig
    assert any(m == "put_workspace" for m, *_ in o.children[0].log), o.children[0].log
    assert res["t"].downloads, res["t"].downloads


async def test_task_dag_reuse():
    o = FakeOrch()
    p = (Plan()
         .add(Task("build", jobs=(Job("b", shell="b"),)))
         .add(Task("test", needs=("build",), jobs=(Job("t", shell="t"),)))
         .add(Task("pkg", needs=("test",), jobs=(Job("p", shell="p"),))))
    s = Scheduler(o)
    res = await s.run(p)
    assert all(r.ok for r in res.values())
    assert p.levels() == [["build"], ["test"], ["pkg"]]
    assert len(o.spawned) == 1, o.spawned


async def test_language_dispatch_builds_right_command():
    o = FakeOrch()
    t = Task("t", jobs=(
        Job("pyc", kind="python", code="print(42)"),
        Job("pyf", kind="python", file="ci/a.py", func="f", kwargs={"x": 1}),
        Job("nd", kind="node", code="console.log(1)"),
        Job("pip", kind="pip", packages=("requests",)),
    ))
    s = Scheduler(o)
    res = await s.run(Plan().add(t))
    assert res["t"].ok, res["t"]
    shells = [e[1] for e in o.children[0].log if e[0] == "run"]
    assert any((x or "").startswith("python3 -c") for x in shells)          # python code
    assert any("__step__" in (x or "") or "importlib" in (x or "") for x in shells)  # python func
    assert any((x or "").startswith("node -e") for x in shells)             # node code
    assert any("pip install" in (x or "") and "requests" in (x or "") for x in shells)  # pip


async def test_python_kind_job_level_pip():
    o = FakeOrch()
    # pip is now on the JOB: only the runner that runs this python job installs it
    t = Task("t", upload={"ci/m.py": "def go(x):\n return x"},
             jobs=(Job("call", kind="python", file="ci/m.py", func="go", kwargs={"x": 1},
                       pip=("aiohttp",), setup="echo prepped"),))
    s = Scheduler(o)
    res = await s.run(Plan().add(t))
    assert res["t"].ok, res["t"]
    shells = [e[1] for e in o.children[0].log if e[0] == "run"]
    assert any("pip install" in (x or "") and "aiohttp" in (x or "") for x in shells), shells
    assert any("importlib" in (x or "") for x in shells), shells


async def test_no_install_when_no_job_needs_it():
    o = FakeOrch()
    # a task with only plain shell jobs and NO pip anywhere -> no pip install runs at all
    t = Task("t", os="ubuntu-latest", jobs=(Job("a", shell="echo a"),))
    s = Scheduler(o)
    res = await s.run(Plan().add(t))
    assert res["t"].ok
    shells = [e[1] for e in o.children[0].log if e[0] == "run"]
    assert not any("pip install" in (x or "") for x in shells), shells


def main():
    test_task_requires_jobs()
    test_language_kinds_validate()
    test_job_validate_kinds()
    test_job_levels()
    asyncio.run(test_dispatch_docker_and_file())
    asyncio.run(test_task_upload_and_download())
    asyncio.run(test_task_dag_reuse())
    asyncio.run(test_language_dispatch_builds_right_command())
    asyncio.run(test_python_kind_job_level_pip())
    asyncio.run(test_no_install_when_no_job_needs_it())
    print("plan tests OK")


if __name__ == "__main__":
    main()
