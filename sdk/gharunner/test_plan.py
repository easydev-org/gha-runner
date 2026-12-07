"""Self-contained tests for Job/Task/Plan (run: python -m gharunner.test_plan)."""
import asyncio
from gharunner import JobResult
from gharunner.plan import Plan, Task, Job, Scheduler


# Default capabilities a fake runner reports (all present, plenty of RAM/disk).
DEFAULT_CAPS = {"os": "linux", "arch": "amd64", "python": True, "python_cmd": "python3",
                "python_lang": "python3", "node": True, "node_cmd": "node", "docker": True,
                "bash": True, "bash_cmd": "bash", "pwsh": True, "pwsh_cmd": "pwsh",
                "powershell": True, "winps": False, "winps_cmd": "", "cmd": True, "cmd_cmd": "cmd",
                "kvm": True, "mem_gb": 16.0, "disk_gb": 50.0}


class FakeChild:
    def __init__(self, os, jobname, caps=None):
        self.os, self.jobname, self.target = os, jobname, os
        self.log = []
        self.caps = dict(DEFAULT_CAPS, os=os, **(caps or {}))
    async def wait_ready(self, timeout=300): return self
    async def put_workspace(self, ws, dest=""): self.log.append(("put_workspace", dest)); return len(ws)
    async def run(self, **kw):
        await asyncio.sleep(0.005)
        arg = kw.get("shell") or kw.get("script") or (" ".join(kw.get("argv") or []))
        self.log.append(("run", arg))
        return JobResult(exit=0, output=["x"], results=["ok"])
    async def probe(self): self.log.append(("probe", "")); return dict(self.caps)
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
    def __init__(self, caps=None): self.n = 0; self.spawned = []; self.children = []; self.caps = caps
    async def spawn(self, os):
        self.n += 1; name = f"r{self.n}"; self.spawned.append((os, name))
        c = FakeChild(os, name, caps=self.caps); self.children.append(c); return c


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
        if (kw.get("shell", "") or kw.get("script", "")).startswith("base64 -w0"):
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
    # DEFAULT: one fresh child per Task (ephemeral GitHub runs; no reuse across Tasks)
    s = Scheduler(o)
    res = await s.run(p)
    assert all(r.ok for r in res.values())
    assert p.levels() == [["build"], ["test"], ["pkg"]]
    assert len(o.spawned) == 3, o.spawned
    # OPT-IN reuse: a single warm child serves all three Tasks
    o2 = FakeOrch()
    res2 = await Scheduler(o2, reuse_runners=True).run(p)
    assert all(r.ok for r in res2.values())
    assert len(o2.spawned) == 1, o2.spawned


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
    # python/node inline source now goes as a SCRIPT (not a shell -c line): platform-portable
    assert any("print(42)" in (x or "") for x in shells)                     # python code
    assert any("importlib" in (x or "") for x in shells)                     # python func bootstrap
    assert any("console.log(1)" in (x or "") for x in shells)                # node code
    assert any("pip install" in (x or "") and "requests" in (x or "") for x in shells)  # pip (argv)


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


def test_select_targets_and_presets():
    p = (Plan()
         .add(Task("detect", jobs=(Job("d", shell="d"),)))
         .add(Task("build", needs=("detect",), jobs=(Job("b", shell="b"),)))
         .add(Task("test", needs=("build",), jobs=(Job("t", shell="t"),)))
         .add(Task("lint", jobs=(Job("l", shell="l"),))))
    p.preset("check", ["lint", "test"])
    p.preset("compile", "build")
    # "all" -> everything, in dependency order
    assert p.select("all") == ["detect", "build", "test", "lint"]
    # a single task pulls in its needs
    assert p.select("test") == ["detect", "build", "test"]
    # a preset expands to its tasks + their deps
    assert p.select("compile") == ["detect", "build"]
    assert p.select("check") == ["detect", "build", "test", "lint"]
    # mixed
    assert p.select(["lint", "build"]) == ["detect", "build", "lint"]
    for bad in ("nope", ["all", "x"]):
        try: p.select(bad); assert False, bad
        except ValueError: pass


async def test_run_only_selected_targets():
    # only "lint" is requested: the build/test branch must NOT run (no runner spent on it)
    o = FakeOrch()
    p = (Plan()
         .add(Task("build", needs=("detect",), jobs=(Job("b", shell="b"),)))
         .add(Task("detect", jobs=(Job("d", shell="d"),)))
         .add(Task("lint", jobs=(Job("l", shell="l"),))))
    p.preset("check", ["lint"])
    res = await Scheduler(o).run(p, targets="check")
    assert set(res) == {"lint"}, res
    assert res["lint"].ok
    assert all("build" not in e[1] for e in o.children[0].log if e[0] == "run")


async def test_when_skips_task_and_downstream():
    # "regen" runs only if "detect" printed "changed"; a dynamic Python predicate decides.
    def only_if_changed(ctx):
        return "changed" in ctx.output("detect", "diff")

    o = FakeOrch()
    # make detect's output say "noop" -> regen skipped -> downstream "deploy" skipped
    orig = FakeChild.run
    async def run(self, **kw):
        r = await orig(self, **kw)
        from gharunner import JobResult
        return JobResult(exit=0, output=["noop"], results=["ok"])
    FakeChild.run = run
    try:
        p = (Plan()
             .add(Task("detect", jobs=(Job("diff", shell="git diff"),)))
             .add(Task("regen", needs=("detect",), when=only_if_changed, jobs=(Job("g", shell="buf generate"),)))
             .add(Task("deploy", needs=("regen",), jobs=(Job("d", shell="deploy"),))))
        res = await Scheduler(o).run(p)
    finally:
        FakeChild.run = orig
    assert res["detect"].ok
    assert res["regen"].skipped and "when" in res["regen"].error, res["regen"]
    assert res["deploy"].skipped, res["deploy"]
    # regen's job never dispatched
    assert all("buf generate" not in (e[1] or "") for e in o.children[0].log if e[0] == "run")


async def test_when_true_runs():
    o = FakeOrch()
    p = (Plan()
         .add(Task("a", jobs=(Job("x", shell="x"),)))
         .add(Task("b", needs=("a",), when=lambda ctx: True, jobs=(Job("y", shell="y"),))))
    res = await Scheduler(o).run(p)
    assert res["a"].ok and res["b"].ok and not res["b"].skipped


async def test_repeat_runs_task_n_times_in_parallel():
    o = FakeOrch()
    t = Task("flaky", os="ubuntu-latest", repeat=3, jobs=(Job("x", shell="x"),))
    res = await Scheduler(o).run(Plan().add(t))
    tr = res["flaky"]
    assert tr.ok and len(tr.variants) == 3, tr
    # three separate runners were used (spawned 3 times)
    assert len(o.spawned) == 3, o.spawned


async def test_cmd_kind_is_a_batch_script():
    o = FakeOrch()
    tricky = 'echo %USERPROFILE% & echo "quoted ^& ampersand" && echo done\r\n'
    t = Task("t", jobs=(Job("c", kind="cmd", code=tricky),))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["t"].ok, res["t"]
    scripts = [e[1] for e in o.children[0].log if e[0] == "run"]
    assert any(tricky in sc for sc in scripts), scripts          # sent verbatim as a .bat script


async def test_cmd_absent_fails_fast():
    o = FakeOrch(caps={"cmd": False})
    t = Task("t", jobs=(Job("c", kind="cmd", code="echo hi"),))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["t"].failed and "cmd" in res["t"].error, res["t"]


async def test_shell_and_powershell_are_script_jobs():
    # shell= / powershell code= is sent as a whole SCRIPT (script+lang), never a shell string: tricky
    # characters must survive verbatim, unchanged.
    o = FakeOrch()
    tricky_sh = r'''echo "$HOME and $(whoami) with \back\slash and a\ttab"; x="a b"'''
    tricky_ps = r'''Write-Output "C:\path\to\file $env:USERPROFILE `"quoted`""'''
    t = Task("t", jobs=(
        Job("b", kind="shell", shell=tricky_sh),
        Job("p", kind="powershell", code=tricky_ps),
    ))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["t"].ok, res["t"]
    log = o.children[0].log
    runs = [e for e in log if e[0] == "run"]
    # both went as `script=` (whole source), NOT via a shell line built from the code
    scripts = [e[1] for e in runs]
    assert any(tricky_sh in sc for sc in scripts), scripts
    assert any(tricky_ps in sc for sc in scripts), scripts


async def test_probe_runs_for_every_task():
    # a probe happens on the assigned runner BEFORE its jobs; two tasks -> two probes
    o = FakeOrch()
    p = (Plan()
         .add(Task("a", jobs=(Job("x", shell="x"),)))
         .add(Task("b", needs=("a",), jobs=(Job("y", shell="y"),))))
    res = await Scheduler(o).run(p)
    assert all(r.ok for r in res.values()), res
    # one capability probe per Task, on whichever child served it (no reuse -> 2 children, 1 probe each)
    probes = sum(1 for c in o.children for e in c.log if e[0] == "probe")
    assert probes >= 2, probes


async def test_missing_cap_fails_task_downstream_skipped():
    # docker missing -> Task "build" fails up front (its job never runs), "pkg" depends on it -> skipped
    o = FakeOrch(caps={"docker": False})
    p = (Plan()
         .add(Task("build", needs_caps=("docker",), jobs=(Job("up", kind="docker", action="up", dir="ci"),)))
         .add(Task("pkg", needs=("build",), jobs=(Job("pack", shell="zip -r x.zip ."),))))
    res = await Scheduler(o).run(p)
    assert res["build"].error.startswith("capability not met"), res["build"]
    assert "docker" in res["build"].error
    # the docker job was never dispatched
    assert all(e[0] != "compose_up" for e in o.children[0].log), o.children[0].log
    # downstream is SKIPPED, not failed, and got no runner
    assert res["pkg"].skipped and not res["pkg"].ok, res["pkg"]
    assert "dependency" in res["pkg"].error
    assert len(o.spawned) == 1, o.spawned  # pkg never allocated a runner


async def test_implicit_caps_from_kind():
    # a docker/nod/python job IMPLIES its capability even with no explicit needs_caps
    o = FakeOrch(caps={"node": False})
    t = Task("t", jobs=(Job("js", kind="node", code="console.log(1)"),))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["t"].error.startswith("capability not met") and "node" in res["t"].error, res["t"]


async def test_job_needs_caps_aggregated():
    # capabilities declared on a JOB are checked too (union with Task.needs_caps)
    o = FakeOrch(caps={"kvm": False})
    t = Task("vm", jobs=(Job("run", shell="qemu ...", needs_caps=("kvm",)),))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["vm"].error.startswith("capability not met") and "kvm" in res["vm"].error, res["vm"]
    assert all(e[0] != "run" for e in o.children[0].log)


async def test_mem_disk_caps():
    o = FakeOrch(caps={"mem_gb": 7.0, "disk_gb": 4.0})
    t = Task("big", needs_caps=("mem_gb>=16", "disk_gb>=20"), jobs=(Job("x", shell="x"),))
    res = await Scheduler(o).run(Plan().add(t))
    assert res["big"].error.startswith("capability not met"), res["big"]
    # mem checked first, reported as missing
    assert "mem" in res["big"].error, res["big"]
    # a satis-fiable requirement passes
    o2 = FakeOrch(caps={"mem_gb": 64.0, "disk_gb": 100.0})
    res2 = await Scheduler(o2).run(Plan().add(Task("ok", needs_caps=("mem>=8", "disk>=10"),
                                                     jobs=(Job("x", shell="x"),))))
    assert res2["ok"].ok, res2["ok"]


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
    test_select_targets_and_presets()
    asyncio.run(test_run_only_selected_targets())
    asyncio.run(test_when_skips_task_and_downstream())
    asyncio.run(test_when_true_runs())
    asyncio.run(test_repeat_runs_task_n_times_in_parallel())
    asyncio.run(test_cmd_kind_is_a_batch_script())
    asyncio.run(test_cmd_absent_fails_fast())
    asyncio.run(test_shell_and_powershell_are_script_jobs())
    asyncio.run(test_probe_runs_for_every_task())
    asyncio.run(test_missing_cap_fails_task_downstream_skipped())
    asyncio.run(test_implicit_caps_from_kind())
    asyncio.run(test_job_needs_caps_aggregated())
    asyncio.run(test_mem_disk_caps())
    print("plan tests OK")


if __name__ == "__main__":
    main()
