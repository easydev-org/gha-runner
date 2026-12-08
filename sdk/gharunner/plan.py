"""Declarative orchestration on top of the gharunner SDK — strict three-layer model.

Three objects, no ambiguity:

  Job    - the ONLY executable unit == one agent job (independent process/output). `kind` selects WHAT:
             "shell"   shell=<line>  (ALWAYS run as a BASH script on every OS, incl. Windows)
             "python" / "node" / "powershell" / "cmd"  (whole scripts, no escaping)
             "docker"  action="up"|"down"|"pull"|"run"   (all docker goes through here)
             "file"    action="get"|"put"                (small or large, auto-chosen)
             "release" action="upload"|"download"        (GitHub release assets)
           `needs` orders Jobs INSIDE a Task; independent Jobs run in PARALLEL on the one runner.

  Task   - what ONE runner does: `os`, a set of Jobs, optional `upload=` (a Workspace or dict of files
           sent once to the runner) and `download=[...]` (paths to pull back when the Task ends), plus
           `needs` against other TASKS.

  Plan   - a DAG of Tasks (cross-runner). The Scheduler runs ready Tasks in parallel, one runner per
           Task, reuses an idle runner for a later Task of the same OS, and releases idle runners.

CAPABILITY PROBE (per Task): once a Task's runner is assigned - and before ANY of its Jobs run - the
runner is measured on the agent (os/arch/python/node/docker/kvm/mem_gb/disk_gb). The union of
Task.needs_caps, each Job.needs_caps, and the capabilities implied by job kinds (python/pip->python,
node->node, docker->docker) is checked; the first miss fails the Task at once (its Jobs are skipped,
never dispatched) and every downstream Task is SKIPPED without allocating a runner.

So: runner -> runs a Task -> which runs several Jobs (a Job is the observable unit = one agent job, i.e.
the "step"). Jobs/Steps are never raw scripts written outside this model.
"""
from __future__ import annotations

import asyncio
import json
import os
import base64
import shlex
import time
from dataclasses import dataclass, field

from . import AsyncChild, AsyncOrchestrator, JobResult, Workspace


# ============================ Job (one action, the only executable unit) ============================

@dataclass
class Job:
    """One action on a runner. `kind` picks WHAT; `action` sub-selects (docker/file/release)."""

    name: str
    kind: str = "shell"
    action: str = ""                # sub-action for kind in {docker, file, release}

    # shell (whole bash script) / shared extras
    shell: str = ""
    args: tuple[str, ...] = ()
    cwd: str = ""
    env: dict[str, str] = field(default_factory=dict)

    # docker (kind="docker")
    dir: str = ""                   # compose dir (up/down)
    build: bool = True              # up: --build
    detach: bool = True             # up: -d
    image: str = ""                 # pull / run image
    command: str = ""               # run: command line inside the container
    volumes: tuple[str, ...] = ()   # run: -v host:container
    docker_args: tuple[str, ...] = ()  # run: extra `docker run` flags

    # file (kind="file")
    src: str = ""                   # get: url or oci ref; put: local path on runner
    dst: str = ""                   # get: path on runner / dir; put: oci ref
    content: str | bytes = ""       # convenience: write inline content to dst
    mode: int = 0o644

    # release (kind="release")
    repo: str = ""
    tag: str = ""
    asset: str = ""

    # transfer auth
    token: str = ""
    token_env: str = "GH_TOKEN"

    # python / node / pip (language-specific job kinds)
    file: str = ""                  # run this file (python: also for file+func; node: the .js)
    code: str = ""                  # inline source to run directly (python -c / node -e)
    func: str = ""                  # python: call this function inside `file`
    call: str = ""                  # python: "pkg.mod:func" (import an installed module)
    kwargs: dict = field(default_factory=dict)   # keyword args passed to func (JSON-safe)
    packages: tuple[str, ...] = ()  # pip: packages to install

    # install (Job-level): run ON the runner before THIS job, once per runner+signature. Use it to get
    # the libraries a python/most jobs need. NOT applied to runners that never run this job.
    pip: tuple[str, ...] = ()
    requirements: str = ""   # a requirements.txt inside the Task upload (relative path)
    setup: str = ""          # any one-time shell line (e.g. "pip install -e ci/lib", apt-get ...)

    # required environment capabilities, checked on the runner BEFORE the job runs. Missing -> the job
    # (and its Task) fail immediately instead of dying halfway. e.g. ("docker",), ("kvm","python").
    needs_caps: tuple[str, ...] = ()

    # ordering / retry
    needs: tuple[str, ...] = ()
    timeout: int = 900
    retries: int = 0

    KINDS = ("shell", "python", "node", "powershell", "pwsh", "cmd", "pip", "docker", "file", "release")

    def validate(self) -> None:
        if not self.name:
            raise ValueError("job needs a name")
        if self.kind not in self.KINDS:
            raise ValueError(f"job {self.name!r}: unknown kind {self.kind!r} (want {self.KINDS})")
        if self.kind == "shell" and not self.shell:
            raise ValueError(f"job {self.name!r}: kind=shell needs shell=")
        if self.kind == "python":
            ok = (self.code or self.file or (self.call and ":" in self.call))
            if not ok:
                raise ValueError(f"job {self.name!r}: kind=python needs code= / file= / call='pkg:func'")
            if self.func and not self.file and not self.call:
                raise ValueError(f"job {self.name!r}: python func= needs file=")
        if self.kind == "node":
            if not (self.code or self.file):
                raise ValueError(f"job {self.name!r}: kind=node needs code= or file=")
        if self.kind in ("powershell", "pwsh", "cmd"):
            if not (self.code or self.file):
                raise ValueError(f"job {self.name!r}: kind={self.kind} needs code= (the whole script) or file=")
        if self.kind == "pip":
            if not (self.packages or self.requirements):
                raise ValueError(f"job {self.name!r}: kind=pip needs packages= or requirements=")
        if self.kind == "docker":
            if self.action not in ("up", "down", "pull", "run"):
                raise ValueError(f"job {self.name!r}: docker action must be up/down/pull/run")
            if self.action in ("up", "down") and not self.dir:
                raise ValueError(f"job {self.name!r}: docker {self.action} needs dir=")
            if self.action in ("pull", "run") and not self.image:
                raise ValueError(f"job {self.name!r}: docker {self.action} needs image=")
        if self.kind == "file":
            if self.action not in ("get", "put"):
                raise ValueError(f"job {self.name!r}: file action must be get/put")
            if self.action == "get" and not self.src:
                raise ValueError(f"job {self.name!r}: file get needs src= (url or oci ref)")
            if self.action == "get" and not (self.dst or self.content):
                raise ValueError(f"job {self.name!r}: file get needs dst=")
            if self.action == "put" and not (self.content or self.src):
                raise ValueError(f"job {self.name!r}: file put needs content= or src=")
            if self.action == "put" and not self.dst:
                raise ValueError(f"job {self.name!r}: file put needs dst= (oci ref)")
        if self.kind == "release":
            if self.action not in ("upload", "download"):
                raise ValueError(f"job {self.name!r}: release action must be upload/download")
            if self.action == "upload" and not (self.src and self.tag):
                raise ValueError(f"job {self.name!r}: release upload needs src= and tag=")
            if self.action == "download" and not (self.tag and self.asset and self.dst):
                raise ValueError(f"job {self.name!r}: release download needs tag= asset= dst=")


# ============================ Task (what ONE runner does) ============================

@dataclass
class Task:
    """What one runner does: a DAG of Jobs on a single OS, an optional upload, and cross-task `needs`."""

    name: str
    os: str = "ubuntu-latest"
    jobs: tuple[Job, ...] = ()
    upload: Workspace | dict[str, str | bytes] | None = None  # sent once to the runner before the jobs
    upload_dest: str = ""
    download: tuple[str, ...] = ()   # runner paths pulled back to the orchestrator after the Task
    needs: tuple[str, ...] = ()      # other TASKS in the Plan
    needs_caps: tuple[str, ...] = () # capabilities this Task requires on its runner
    fails_fast: bool = True

    # when: an OPTIONAL Python predicate evaluated at dispatch time (after this Task's `needs` are done).
    # Signature: when(ctx) -> truthy/falsy, where ctx is a RunContext (ctx.output(task[,job]), ctx.result,
    # ctx.ok, ctx.downloads, ctx.env, ctx.orch, ctx.plan). Return falsy -> this Task is SKIPPED (not run),
    # and anything that `needs` it is skipped too. Use it for "only regenerate when the proto changed".
    when: object | None = None
    # repeat: run this Task N times IN PARALLEL, each on its own runner (multi-path / flakiness checks).
    # All N must succeed for the Task to be ok. 1 = normal (default).
    repeat: int = 1

    # (install moved to the JOB: only a runner that runs a job needing libs installs them)

    def __post_init__(self):
        if not self.jobs:
            raise ValueError(f"task {self.name!r}: must contain at least one Job "
                             "(a Task may not run a bare script)")

    @property
    def workspace(self) -> Workspace | None:
        if isinstance(self.upload, dict):
            return Workspace.from_mapping(self.upload)
        return self.upload

    def validate(self) -> None:
        if not self.name:
            raise ValueError("task needs a name")
        names = [j.name for j in self.jobs]
        if len(set(names)) != len(names):
            raise ValueError(f"task {self.name!r}: duplicate job names {names}")
        nameset = set(names)
        for j in self.jobs:
            j.validate()
            for n in j.needs:
                if n not in nameset:
                    raise ValueError(f"task {self.name!r} job {j.name!r} needs unknown job {n!r}")
        self.job_order()

    def job_order(self) -> list[str]:
        jobs = {j.name: j for j in self.jobs}
        order, seen, stack = [], set(), set()

        def visit(n: str):
            if n in seen:
                return
            if n in stack:
                raise ValueError(f"task {self.name!r}: job dependency cycle at {n!r}")
            stack.add(n)
            for d in jobs[n].needs:
                visit(d)
            stack.discard(n)
            seen.add(n)
            order.append(n)

        for n in jobs:
            visit(n)
        return order

    def job_levels(self) -> list[list[str]]:
        jobs = {j.name: j for j in self.jobs}
        level: dict[str, int] = {}
        for n in self.job_order():
            level[n] = 0 if not jobs[n].needs else 1 + max(level[d] for d in jobs[n].needs)
        waves: list[list[str]] = []
        for n in self.job_order():
            w = level[n]
            while len(waves) <= w:
                waves.append([])
            waves[w].append(n)
        return waves


# ============================ results ============================

@dataclass
class JobRun:
    job: str
    jobname: str
    kind: str = ""
    result: JobResult | None = None
    attempts: int = 0
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.error == "" and self.result is not None and self.result.ok


@dataclass
class TaskRun:
    task: str
    os: str
    jobname: str
    jobs: dict[str, JobRun] = field(default_factory=dict)
    downloads: list[str] = field(default_factory=list)  # local paths pulled back
    error: str = ""
    skipped: bool = False  # an upstream Task failed, so this one never ran (distinct from failed)
    variants: list["TaskRun"] = field(default_factory=list)  # repeat>1: one TaskRun per parallel copy

    def output(self, job: str = "") -> str:
        """Combined text of one job (or of all jobs) - handy inside a downstream `when`."""
        if job:
            jr = self.jobs.get(job)
            return (jr.result.text if jr and jr.result else "") or ""
        return "\n".join((jr.result.text if jr.result else "") for jr in self.jobs.values())

    @property
    def failed(self) -> bool:
        return not self.skipped and (self.error != "" or not all(j.ok for j in self.jobs.values()))

    @property
    def ok(self) -> bool:
        return not self.skipped and self.error == "" and all(j.ok for j in self.jobs.values())


# ============================ Plan ============================

class Plan:
    def __init__(self, tasks: list[Task] | None = None):
        self._tasks: dict[str, Task] = {}
        self._presets: dict[str, list[str]] = {}
        # Presets whose tasks must run WITHOUT their `needs` (e.g. smoke-only: the disk is already
        # published, so prepare is skipped). This is a property of the PRESET, not of a task-name suffix.
        self._preset_no_deps: set[str] = set()
        for t in tasks or []:
            self.add(t)

    def add(self, task: Task) -> "Plan":
        if task.name in self._tasks:
            raise ValueError(f"duplicate task {task.name!r}")
        self._tasks[task.name] = task
        return self

    def __len__(self): return len(self._tasks)
    def __iter__(self): return iter(self._tasks.values())
    def __getitem__(self, name): return self._tasks[name]
    def __contains__(self, name): return name in self._tasks
    def names(self) -> list[str]: return list(self._tasks)

    def preset(self, name: str, tasks: "str | list[str] | tuple[str, ...]", *,
               no_deps: bool = False) -> "Plan":
        """Name a RUN SET: a subset of tasks to run together (e.g. "check", "compile", "ci").
        Then `plan.run(orch, targets="compile")` runs just those (plus their dependencies).

        `no_deps=True` marks this preset as running its tasks WITHOUT their `needs` - use it for a
        smoke-only set whose disks are already published, so the slow prepare/build is skipped."""
        self._presets[name] = [tasks] if isinstance(tasks, str) else list(tasks)
        if no_deps:
            self._preset_no_deps.add(name)
        else:
            self._preset_no_deps.discard(name)
        return self

    @property
    def presets(self) -> dict[str, list[str]]:
        return dict(self._presets)

    def preset_runs_no_deps(self, targets) -> bool:
        """True if ANY named target is a no_deps preset (smoke-only). A single plain task name is not."""
        if isinstance(targets, str):
            targets = [targets]
        return any(t in self._preset_no_deps for t in (targets or []))

    def select(self, targets="all", *, follow_deps=True) -> list[str]:
        """Resolve a run target into the set of Task names to run, INCLUDING the transitive dependency
        closure (a Task always brings the Tasks it `needs`). Accepts:
            "all"                     -> every Task
            "compile"                 -> a preset defined with .preset(...)
            "build"                   -> a single Task name
            ["check", "compile"]      -> several names / presets mixed
        Unknown names raise ValueError.

        If a named preset was declared with `no_deps=True` (smoke-only: disk already published), its
        Tasks are selected WITHOUT pulling their `needs`. `follow_deps=False` forces that for plain
        names too. The scheduler's `upstream_block` treats a `needs` absent from `results` as "no
        information" and lets the task run."""
        if isinstance(targets, str):
            targets = [targets]
        # DERIVE follow_deps from a no_deps PRESET unless the caller forced follow_deps=False.
        if follow_deps and targets and any(t in self._preset_no_deps for t in targets):
            follow_deps = False
        if targets is None or targets == "all" or targets == ["all"]:
            roots = list(self._tasks)
        else:
            if isinstance(targets, str):
                targets = [targets]
            roots, seen = [], set()
            for tgt in targets:
                if tgt in self._presets:
                    names = self._presets[tgt]
                elif tgt in self._tasks:
                    names = [tgt]
                else:
                    raise ValueError(f"unknown target or preset {tgt!r} "
                                     f"(tasks: {list(self._tasks)}, presets: {list(self._presets)})")
                for n in names:
                    if n not in seen:
                        seen.add(n)
                        roots.append(n)
        # expand to the dependency closure
        out, stack, seen = [], list(roots), set()
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            if n not in self._tasks:
                raise ValueError(f"target needs unknown task {n!r}")
            seen.add(n)
            out.append(n)
            if follow_deps:
                stack.extend(self._tasks[n].needs)
        # keep topological order
        order = self.toposort()
        return [n for n in order if n in seen]

    def validate(self) -> None:
        for t in self._tasks.values():
            t.validate()
            for n in t.needs:
                if n not in self._tasks:
                    raise ValueError(f"task {t.name!r} needs unknown task {n!r}")
        self.toposort()

    def toposort(self) -> list[str]:
        order, seen, stack = [], set(), set()

        def visit(n: str):
            if n in seen:
                return
            if n in stack:
                raise ValueError(f"dependency cycle at {n!r}")
            stack.add(n)
            for dep in self._tasks[n].needs:
                visit(dep)
            stack.discard(n)
            seen.add(n)
            order.append(n)

        for name in self._tasks:
            visit(name)
        return order

    def levels(self) -> list[list[str]]:
        level: dict[str, int] = {}
        for n in self.toposort():
            level[n] = 0 if not self._tasks[n].needs else 1 + max(level[d] for d in self._tasks[n].needs)
        waves: list[list[str]] = []
        for n in self.toposort():
            w = level[n]
            while len(waves) <= w:
                waves.append([])
            waves[w].append(n)
        return waves

    def critical_path(self) -> list[str]:
        best: dict[str, list[str]] = {}

        def path(n: str) -> list[str]:
            if n in best:
                return best[n]
            if not self._tasks[n].needs:
                best[n] = [n]
            else:
                cand = max((path(d) for d in self._tasks[n].needs), key=len)
                best[n] = cand + [n]
            return best[n]

        return max((path(n) for n in self._tasks), key=len) if self._tasks else []

    def ready(self, done: set[str]) -> list[Task]:
        return [t for n, t in self._tasks.items() if n not in done and all(d in done for d in t.needs)]

    def by_os(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for t in self._tasks.values():
            out.setdefault(t.os, []).append(t.name)
        return out


# ============================ capabilities ============================

def _cap_error(caps: dict, need: str) -> str:
    """Check ONE capability requirement against a measured `caps` dict. Returns "" if satisfied, else a
    human string saying what is missing. Grammar:
        "docker" | "kvm" | "python" | "node"        -> the boolean capability must be true
        "mem_gb>=N"  / "mem>=N"                     -> measured RAM (GB) at least N
        "disk_gb>=N" / "disk>=N"                    -> measured free disk (GB) at least N
    """
    req = need.strip()
    low = req.lower()
    if low in ("docker", "kvm", "python", "node", "bash", "powershell", "pwsh", "cmd"):
        return "" if caps.get(low) else f"missing capability {low!r}"
    # numeric thresholds against measured memory / disk (disk = the default workspace drive).
    ranges = {
        "mem_gb": ("mem_gb", "mem"), "mem": ("mem_gb", "mem"),
        "disk_gb": ("disk_gb", "disk"), "disk": ("disk_gb", "disk"),
    }
    for prefix, (field, label) in ranges.items():
        for op in (">=", ">", "<=", "<"):
            if low.startswith(prefix + op):
                try:
                    want = float(low[len(prefix) + len(op):].strip())
                except ValueError:
                    return f"bad capability {req!r}"
                have = caps.get(field, 0) or 0
                ok = {">=": have >= want, ">": have > want,
                      "<=": have <= want, "<": have < want}[op]
                if ok:
                    return ""
                return f"needs {label} {op} {want:g}GB but runner has {have:g}GB"
    return f"unknown capability {req!r}"


def _caps_error(caps: dict, needs: tuple[str, ...] | list[str]) -> str:
    """First unmet requirement, or "" when all are satisfied."""
    for n in needs or ():
        e = _cap_error(caps, n)
        if e:
            return e
    return ""


# A Job kind IMPLIES the capability it needs, so users get fail-fast protection without declaring it.
# NOTE: "bash" here is a CAPABILITY name (the shell used to run kind=shell), not a job kind.
_IMPLICIT_CAPS = {"shell": "bash", "python": "python", "pip": "python", "node": "node",
                  "docker": "docker", "powershell": "powershell", "pwsh": "powershell", "cmd": "cmd"}


def _task_caps(t: "Task") -> tuple[str, ...]:
    """The union of explicit needs_caps (Task + each Job) and the capabilities implied by job kinds."""
    need: list[str] = list(t.needs_caps)
    for j in t.jobs:
        need += list(j.needs_caps)
        imp = _IMPLICIT_CAPS.get(j.kind)
        if imp:
            need.append(imp)
    return tuple(dict.fromkeys(need))  # ordered, de-duplicated


# ============================ Runner ============================

@dataclass
class Runner:
    child: AsyncChild
    os: str
    state: str = "ready"
    last_active: float = field(default_factory=time.monotonic)
    tasks: int = 0
    uploaded: Workspace | None = None
    prepared: frozenset = frozenset()   # setup "signature" already applied on this runner
    caps: dict = field(default_factory=dict)  # measured capabilities for the CURRENT Task (per-Task probe)

    @property
    def python_cmd(self) -> str:
        return self.caps.get("python_cmd") or "python3"

    @property
    def node_cmd(self) -> str:
        return self.caps.get("node_cmd") or "node"

    @property
    def python_lang(self) -> str:
        # agentkit lang name; "python3" everywhere it exists, "python" on Windows-only installs.
        return self.caps.get("python_lang") or "python3"

    @property
    def bash_lang(self) -> str:
        # agentkit lang name: "bash" when present, else "sh" (always present on unix / Git Bash on win).
        return "bash" if self.caps.get("bash") else "sh"

    @property
    def ps_cmd(self) -> str:
        return self.caps.get("pwsh_cmd") or self.caps.get("winps_cmd") or "pwsh"

    @property
    def ps_lang(self) -> str:
        # prefer PowerShell 7 (pwsh, cross-platform); fall back to Windows PowerShell on Windows.
        return "pwsh" if self.caps.get("pwsh") else "powershell"

    @property
    def cmd_cmd(self) -> str:
        return self.caps.get("cmd_cmd") or "cmd"



# ============================ RunContext (for `when`) ============================

class RunContext:
    """Passed to a Task's `when(ctx)` predicate at dispatch time. Read-only views of what already ran, so
    a predicate can decide dynamically, e.g.::

        def only_if_proto_changed(ctx):
            changed = ctx.output("detect", "diff")      # a prior Task's job output
            return "proto" in changed

        Task("regen", needs=("detect",), when=only_if_proto_changed, jobs=(...))

    Attributes:
        task      - the Task being decided
        plan      - the whole Plan (inspect any Task definition)
        results   - {task_name: TaskRun} for every task that has finished so far
        orch      - the AsyncOrchestrator (spawn/run helpers if a predicate needs live work)
        env       - os.environ (so CI inputs like GITHUB_EVENT_NAME are visible)
    """

    def __init__(self, task: "Task", plan: "Plan", results: dict, orch, env: dict | None = None):
        self.task = task
        self.plan = plan
        self.results = results
        self.orch = orch
        self.env = env if env is not None else __import__("os").environ

    def result(self, task: str) -> "TaskRun | None":
        return self.results.get(task)

    def ok(self, task: str) -> bool:
        r = self.results.get(task)
        return bool(r and r.ok)

    def output(self, task: str, job: str = "") -> str:
        r = self.results.get(task)
        return r.output(job) if r else ""

    def downloads(self, task: str) -> list[str]:
        r = self.results.get(task)
        return list(r.downloads) if r else []


# ============================ Scheduler ============================

class Scheduler:
    def __init__(self, orch: AsyncOrchestrator, *, idle_timeout: float = 120.0,
                 max_per_os: int = 8, keep_warm: bool = False, collect_dir: str = "artifacts",
                 reuse_runners: bool = False, debug: bool = False):
        self.o = orch
        self.idle_timeout = idle_timeout
        self.max_per_os = max_per_os
        self.keep_warm = keep_warm
        # debug=True: when a Task FAILS, do NOT finish/cancel its runner - keep the agent online and
        # mark it `idle` in the relay so the user can inspect the live machine (`run --job <jobname>
        # --line ...`). A Task that SUCCEEDS still finishes normally.
        self.debug = debug
        # Children are ephemeral GitHub runs: after a Task the child may finish/exit, so REUSING it for a
        # later Task makes those jobs hang on a vanished agent. Default: one fresh child per Task; finish
        # it when the Task ends. Set True only for long-lived runners you know persist.
        self.reuse_runners = reuse_runners
        self.collect_dir = collect_dir
        self._idle: dict[str, list[Runner]] = {}
        self._live: dict[str, int] = {}
        self.runners: list[Runner] = []
        self.results: dict[str, TaskRun] = {}

    async def _alive(self, r: Runner) -> bool:
        """Is this reused runner's agent still there? A child self-exits after `finish()` or its
        `max-runtime`; reusing a dead one makes every later job hang on a vanished agent. A cheap
        probe decides."""
        try:
            caps = await r.child.probe()
            return not (isinstance(caps, dict) and caps.get("error"))
        except Exception:  # noqa: BLE001 - no agent / gone
            return False

    async def _take_idle(self, os_name: str) -> Runner | None:
        pool = self._idle.get(os_name, [])
        while pool:
            r = pool.pop()
            if await self._alive(r):
                r.state, r.last_active = "busy", time.monotonic()
                return r
            # dead: forget it (it already exited; just drop from the live count)
            self._live[os_name] = max(0, self._live.get(os_name, 0) - 1)
        return None

    async def _acquire(self, os_name: str) -> Runner:
        r = await self._take_idle(os_name)
        if r is not None:
            return r
        while self._live.get(os_name, 0) >= self.max_per_os:
            await asyncio.sleep(0.2)
            r = await self._take_idle(os_name)
            if r is not None:
                return r
        r = Runner(child=await self.o.spawn(os_name), os=os_name, state="spawning")
        await r.child.wait_ready()
        r.state, r.last_active = "busy", time.monotonic()
        self._live[os_name] = self._live.get(os_name, 0) + 1
        self.runners.append(r)
        return r

    def _release(self, r: Runner) -> None:
        r.state, r.last_active = "idle", time.monotonic()
        self._idle.setdefault(r.os, []).append(r)

    async def _finish(self, r: Runner) -> None:
        try:
            await r.child.finish()
        except Exception:
            try:
                await r.child.cancel()
            except Exception:
                pass
        r.state = "dead"
        self._live[r.os] = max(0, self._live.get(r.os, 0) - 1)
        pool = self._idle.get(r.os, [])
        if r in pool:
            pool.remove(r)

    async def _reap(self) -> None:
        now = time.monotonic()
        for _, pool in list(self._idle.items()):
            for r in list(pool):
                if now - r.last_active > self.idle_timeout:
                    await self._finish(r)

    async def _probe(self, r: Runner) -> dict:
        """Measure this runner's capabilities ON the agent. Called for EVERY Task, after the runner is
        assigned and before any of its Jobs run, so a missing capability is caught up front."""
        try:
            caps = await r.child.probe()
        except Exception as e:  # noqa: BLE001
            return {"error": f"probe failed: {e}"}
        if "error" in caps and caps.get("error"):
            return {"error": caps["error"]}
        return caps

    # ---- dispatch one Job to the child ----
    async def _dispatch(self, r: Runner, j: Job) -> JobResult:
        c = r.child
        if j.kind == "shell":
            # `shell=` is ALWAYS run as a BASH script on every OS (Windows uses Git Bash), never the
            # OS default shell - so $VAR, [[ ]], $(...), pipes and quoting mean the same everywhere and
            # there is no cmd.exe %VAR%/^ divergence. Implicit capability 'bash' fails fast if absent.
            return await c.run(script=j.shell, lang=r.bash_lang, args=list(j.args),
                               cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind == "python":
            # A python JOB, like a shell job but python. We pass a COMPLETE SCRIPT to the agent
            # (script+lang) or an argv - NOT a POSIX shell line - so the exact same job runs on
            # linux/mac (bash) and windows (cmd.exe) with identical quoting. Forms:
            #   code="..."            -> run the inline source
            #   file="ci/x.py"        -> run that file (args appended)
            #   file="ci/x.py",func="f",kwargs={} -> import the file and CALL f(**kwargs)
            #   call="pkg.mod:f"      -> import an installed module and call f(**kwargs)
            if j.code:
                # inline source, run as a script file
                return await c.run(script=j.code, lang=r.python_lang, args=list(j.args),
                                   cwd=j.cwd, env=j.env, timeout=j.timeout)
            if j.file and not (j.func or j.call):
                # plain file: run it directly (args appended)
                argv = [r.python_cmd, j.file] + [str(a) for a in j.args]
                return await c.run(argv=argv, cwd=j.cwd, env=j.env, timeout=j.timeout)
            # file+func or call="pkg:func": a fixed bootstrap imports and CALLS the function
            if j.file:
                mod, fn, mode = j.file, j.func, "file"
            else:
                mod, _, fn = j.call.partition(":")
                mode = "call"
            boot_args = [mode, mod, fn, json.dumps(j.kwargs)]
            return await c.run(script=_PY_BOOT, lang=r.python_lang, args=boot_args,
                               cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind == "node":
            if j.code:
                return await c.run(script=j.code, lang="node", args=list(j.args),
                                   cwd=j.cwd, env=j.env, timeout=j.timeout)
            argv = [r.node_cmd, j.file] + [str(a) for a in j.args]
            return await c.run(argv=argv, cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind in ("powershell", "pwsh"):
            # A PowerShell JOB: `code=` is a WHOLE .ps1 script, sent as a script FILE and run by
            # pwsh (PS7, cross-platform) or powershell.exe - never on a command line, so nothing is
            # escaped. Write it in a triple-quoted string.
            if j.code:
                return await c.run(script=j.code, lang=r.ps_lang, args=list(j.args),
                                   cwd=j.cwd, env=j.env, timeout=j.timeout)
            argv = [r.ps_cmd, "-NoProfile", "-File", j.file] + [str(a) for a in j.args]
            return await c.run(argv=argv, cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind == "cmd":
            # A Windows cmd.exe JOB (classic batch). `code=` is a WHOLE .bat script, sent as a file and
            # run by cmd.exe - never on a command line, so %VAR%, quotes, ^, & and newlines are literal.
            # (Windows only: the capability probe implies 'cmd', which is absent elsewhere -> fail-fast.)
            if j.code:
                return await c.run(script=j.code, lang="cmd", args=list(j.args),
                                   cwd=j.cwd, env=j.env, timeout=j.timeout)
            argv = [r.cmd_cmd, "/d", "/s", "/c", j.file] + [str(a) for a in j.args]
            return await c.run(argv=argv, cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind == "pip":
            # A dedicated "install libraries" job. argv (no shell), robust across PEP-668
            # (macOS/Homebrew, Debian) and identical on Windows: try --user, then
            # --user --break-system-packages, then --break-system-packages.
            base = [r.python_cmd, "-m", "pip", "install", "--quiet"]
            target = list(j.packages)
            if j.requirements:
                target += ["-r", j.requirements]
            last = None
            for flags in (["--user"], ["--user", "--break-system-packages"], ["--break-system-packages"]):
                res = await c.run(argv=base + flags + target, cwd=j.cwd, env=j.env, timeout=j.timeout)
                if res.ok:
                    return res
                last = res
            return last
        if j.kind == "docker":
            if j.action == "down":
                return await c.docker_compose_down(j.dir, timeout=j.timeout)
            if j.action == "up":
                return await c.docker_compose_up(j.dir, build=j.build, detach=j.detach, timeout=j.timeout)
            if j.action == "pull":
                return await c.pull_image(j.image, timeout=j.timeout)
            if j.action == "run":
                argv = ["docker", "run", "--rm"]
                for v in j.volumes:
                    argv += ["-v", v]
                argv += list(j.docker_args)
                argv.append(j.image)
                if j.command:
                    argv += shlex.split(j.command)
                return await c.run(argv=argv, cwd=j.cwd, env=j.env, timeout=j.timeout)
        if j.kind == "file":
            if j.action == "get":
                if j.content or (j.src and not _looks_like_url(j.src) and not _looks_like_oci(j.src)):
                    # inline content write, or plain path copy handled as download below
                    import base64 as _b64
                    data = j.content.encode() if isinstance(j.content, str) else j.content
                    b64 = _b64.b64encode(data).decode()
                    cmd = (f'mkdir -p "$(dirname {shlex.quote(j.dst)})" && '
                           f'printf %s {shlex.quote(b64)} | base64 -d > {shlex.quote(j.dst)}')
                    return await c.run(shell=cmd, timeout=j.timeout)
                if _looks_like_oci(j.src):
                    tok = j.token or os.environ.get(j.token_env, "")
                    return await c.pull_oci(j.src, j.dst or ".", token=tok, timeout=j.timeout)
                return await c.download(j.src, j.dst, timeout=j.timeout)
            if j.action == "put":
                import base64 as _b64
                if j.content:
                    data = j.content.encode() if isinstance(j.content, str) else j.content
                    b64 = _b64.b64encode(data).decode()
                    cmd = (f'mkdir -p "$(dirname {shlex.quote(j.dst)})" && '
                           f'printf %s {shlex.quote(b64)} | base64 -d > {shlex.quote(j.dst)}')
                    return await c.run(shell=cmd, timeout=j.timeout)
                tok = j.token or os.environ.get(j.token_env, "")
                return await c.push_oci(j.src, j.dst, token=tok, timeout=j.timeout)
        if j.kind == "release":
            if j.action == "upload":
                return await c.push_release(j.src, j.tag, repo=j.repo, timeout=j.timeout)
            return await c.pull_release(j.repo, j.tag, j.asset, j.dst, timeout=j.timeout)
        raise ValueError(f"unhandled job kind {j.kind!r}")

    async def _install(self, r: Runner, j: Job, upload_dest: str) -> str:
        """Install this JOB's declared libs on this runner, once per (runner, signature). Returns "" or an
        error string. Called only by the job that needs it, so runners that never run it never install.
        pip goes through argv (platform-portable, no shell quoting); `setup` is a shell line run verbatim
        through the runner's own shell (the caller opts into that by writing shell)."""
        sig = frozenset((j.pip, (j.requirements,), (j.setup,)))
        if not sig or sig in r.prepared:
            return ""
        target = list(j.pip)
        if j.requirements:
            target += ["-r", (upload_dest + "/" if upload_dest else "") + j.requirements]
        if target:
            base = [r.python_cmd, "-m", "pip", "install", "--quiet"]
            res = None
            for flags in (["--user"], ["--user", "--break-system-packages"], ["--break-system-packages"]):
                res = await r.child.run(argv=base + flags + target, timeout=1800)
                if res.ok:
                    break
            if res is None or not res.ok:
                err = f"install failed (exit {res.exit if res else '?'}): {(res.text[-500:] if res else '')}"
                return err
        if j.setup:
            # setup is a bash script line (consistent with kind=shell) - runs the same on every OS.
            prep = await r.child.run(script=j.setup, lang=r.bash_lang, timeout=1800)
            if not prep.ok:
                return f"setup failed (exit {prep.exit}): {prep.text[-500:]}"
        r.prepared = r.prepared | {sig}
        return ""

    async def _run_job(self, r: Runner, j: Job, upload_dest: str = "") -> JobRun:
        jr = JobRun(job=j.name, jobname=r.child.jobname, kind=j.kind)
        err = await self._install(r, j, upload_dest)
        if err:
            jr.error = err
            return jr
        for attempt in range(1, j.retries + 2):
            jr.attempts = attempt
            try:
                jr.result = await self._dispatch(r, j)
                if jr.result.ok:
                    return jr
                jr.error = (jr.result.error or f"exit {jr.result.exit}")
            except Exception as e:  # noqa: BLE001
                jr.error = str(e)
            if attempt <= j.retries:
                await asyncio.sleep(min(2 ** attempt, 30))
        return jr

    async def _run_task(self, r: Runner, t: Task) -> TaskRun:
        tr = TaskRun(task=t.name, os=t.os, jobname=r.child.jobname)

        # 1) CAPABILITY PROBE: this runner was just assigned to THIS Task. Measure what it can actually
        # do (os/arch/python/node/docker/kvm/mem/disk) BEFORE running any Job. If a required capability
        # is missing, fail this Task immediately (its Jobs are marked skipped, never run); the run loop
        # then skips every downstream Task. Better to stop here than to discover it halfway through.
        caps = await self._probe(r)
        r.caps = caps
        if caps.get("error"):
            tr.error = f"capability probe failed: {caps['error']}"
            for j in t.jobs:
                tr.jobs[j.name] = JobRun(job=j.name, jobname=r.child.jobname, kind=j.kind,
                                         error="skipped (probe failed)")
            return tr
        miss = _caps_error(caps, _task_caps(t))
        if miss:
            tr.error = f"capability not met: {miss}"
            for j in t.jobs:
                tr.jobs[j.name] = JobRun(job=j.name, jobname=r.child.jobname, kind=j.kind,
                                         error=f"skipped ({miss})")
            return tr

        ws = t.workspace
        if ws is not None and r.uploaded is not ws:
            try:
                await r.child.put_workspace(ws, dest=t.upload_dest)
                r.uploaded = ws
            except Exception as e:  # noqa: BLE001
                tr.error = f"upload: {e}"
                return tr

        jobs = {j.name: j for j in t.jobs}
        pending, inflight, failed = set(jobs), {}, set()

        def ready_jobs():
            return [j for n, j in jobs.items() if n in pending and all(d in tr.jobs for d in j.needs)]

        while pending or inflight:
            if t.fails_fast and failed:
                for n in list(pending):
                    tr.jobs[n] = JobRun(job=n, jobname=r.child.jobname, kind=jobs[n].kind,
                                        error="skipped (task failed)")
                pending.clear(); break
            for j in ready_jobs():
                if j.name in pending:
                    pending.discard(j.name)
                    inflight[j.name] = asyncio.create_task(self._run_job(r, j, t.upload_dest))
            if not inflight:
                for n in pending:
                    tr.jobs[n] = JobRun(job=n, jobname=r.child.jobname, error="unreachable: unmet needs")
                pending.clear(); break
            done, _ = await asyncio.wait(inflight.values(), return_when=asyncio.FIRST_COMPLETED)
            for name, fut in list(inflight.items()):
                if fut in done:
                    jr = fut.result(); tr.jobs[name] = jr
                    if not jr.ok and t.fails_fast:
                        failed.add(name)
                    del inflight[name]
        r.tasks += 1
        r.last_active = time.monotonic()

        # pull back any runner paths the Task asked for (small files, over the agent)
        for path in t.download:
            try:
                import os as _os
                local = _os.path.join(self.collect_dir, t.name, _os.path.basename(path))
                _os.makedirs(_os.path.dirname(local), exist_ok=True)
                data = await _pull(r.child, path)
                with open(local, "wb") as f:
                    f.write(data)
                tr.downloads.append(local)
            except Exception as e:  # noqa: BLE001
                tr.error = (tr.error + f"; download {path}: {e}").strip("; ")
        return tr

    async def run(self, plan: Plan, targets="all", *, no_deps=None) -> dict[str, TaskRun]:
        """Run a Plan. `targets` selects WHAT to run (and pulls in its dependencies):
             "all"                 every Task
             "compile"             a preset (plan.preset("compile", [...]) ) OR a single Task name
             ["check", "compile"]  several names/presets mixed
        Tasks not selected are not run at all (not even as dependencies of nothing).

        `no_deps`: None (default) = let the PRESET decide (a preset declared with no_deps=True, e.g.
        smoke-only, runs without its `needs`); True/False = force it for every target."""
        plan.validate()
        if no_deps is None:
            follow = True  # select() flips this itself when a named preset is a no_deps preset
            selected = set(plan.select(targets, follow_deps=follow))
            eff_no_deps = plan.preset_runs_no_deps(targets if isinstance(targets, list) else [targets])
        else:
            selected = set(plan.select(targets, follow_deps=not no_deps))
            eff_no_deps = no_deps
        pending = set(selected)
        inflight: dict[str, asyncio.Task] = {}

        async def run_one(t: Task):
            r = await self._acquire(t.os)
            tr = None
            try:
                tr = await self._run_task(r, t)
                return tr
            finally:
                held = self.debug and tr is not None and not tr.ok and not tr.skipped
                if self.reuse_runners:
                    self._release(r)
                elif held:
                    # debug: keep the failed runner's agent ALIVE and mark it idle so the user can
                    # inspect the live machine. It is not reused and not finished; it lingers until
                    # the run ends (or the agent's own max-runtime expires).
                    try:
                        await asyncio.to_thread(self.o._sync.set_state, r.child._c, "idle")
                    except Exception:
                        pass
                    print("  [debug] kept runner %s alive (state=idle) after %s FAILED"
                          % (r.child.jobname, t.name), flush=True)
                else:
                    await self._finish(r)
        async def run_repeated(t: Task) -> TaskRun:
            # repeat>1: N copies in PARALLEL, each on its own runner; aggregate into one TaskRun.
            if t.repeat <= 1:
                return await run_one(t)
            tasks = [asyncio.create_task(run_one(t)) for _ in range(t.repeat)]
            runs = list(await asyncio.gather(*tasks))
            agg = TaskRun(task=t.name, os=t.os, jobname=", ".join(x.jobname for x in runs), variants=runs)
            # the aggregate's jobs are the first copy's (for output()); ok reflects ALL copies.
            agg.jobs = runs[0].jobs if runs else {}
            agg.downloads = [d for x in runs for d in x.downloads]
            bad = [x for x in runs if not x.ok]
            if bad:
                agg.error = f"{len(bad)}/{len(runs)} copies failed"
            return agg

        def upstream_block(t: Task) -> str:
            """Why this Task must not run: a dependency failed, or a dependency was skipped."""
            for d in t.needs:
                r = self.results.get(d)
                if r is None:
                    continue
                if r.skipped:
                    return f"dependency {d!r} was skipped"
                if not r.ok:
                    return f"dependency {d!r} did not succeed"
            return ""

        def when_skip(t: Task) -> tuple[bool, str]:
            """Evaluate the Task's `when` predicate. Returns (skip?, reason)."""
            if t.when is None:
                return False, ""
            ctx = RunContext(t, plan, self.results, self.o)
            try:
                verdict = t.when(ctx)
            except Exception as e:  # noqa: BLE001
                return True, f"when() raised: {e}"
            if verdict:
                return False, ""
            return True, "when() returned false"

        while pending or inflight:
            progressed = False
            # no_deps (smoke-only): a selected Task's `needs` are satisfied EXTERNALLY (the disk is
            # already published), so it is ready as soon as it is pending - do NOT wait for a prepare
            # that this run was told to skip.
            ready = [t for t in plan._tasks.values()
                     if t.name in pending and (eff_no_deps or all(d in self.results for d in t.needs))]
            for t in ready:
                pending.discard(t.name)
                progressed = True
                block = upstream_block(t)
                if block:
                    self.results[t.name] = TaskRun(task=t.name, os=t.os, jobname="", skipped=True,
                                                   error=f"skipped ({block})")
                    continue
                skip, why = when_skip(t)
                if skip:
                    self.results[t.name] = TaskRun(task=t.name, os=t.os, jobname="", skipped=True,
                                                   error=f"skipped ({why})")
                    continue
                inflight[t.name] = asyncio.create_task(run_repeated(t))
            if not inflight:
                if progressed:
                    continue  # synchronous skips may have unblocked more tasks; re-evaluate
                for name in pending:
                    self.results[name] = TaskRun(task=name, os=plan[name].os, jobname="",
                                                 error="unreachable: unmet task needs")
                break
            done, _ = await asyncio.wait(inflight.values(), return_when=asyncio.FIRST_COMPLETED)
            for name, fut in list(inflight.items()):
                if fut in done:
                    self.results[name] = fut.result()
                    del inflight[name]
            await self._reap()
        if not self.keep_warm:
            for r in list(self.runners):
                if r.state == "idle":
                    await self._finish(r)
        return self.results



# Fixed bootstrap for kind="python". The user NEVER writes this - they only name a file+func (in the
# uploaded folder) or a "pkg:func". argv: <mode> <target> <func> <kwargs-json>
#   mode=file : target is a .py path; import it by path and call func(**kwargs)
#   mode=call : target is "pkg.mod"; import it and call func(**kwargs)
_PY_BOOT = r"""
import sys, json, importlib, importlib.util, traceback
mode, target, func, kwjson = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
kwargs = json.loads(kwjson) if kwjson else {}
try:
    if mode == "file":
        spec = importlib.util.spec_from_file_location("__step__", target)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    else:
        mod = importlib.import_module(target)
    fn = getattr(mod, func)
    out = fn(**kwargs)
    if out is not None:
        print(out)
except SystemExit:
    raise
except Exception:
    traceback.print_exc()
    sys.exit(1)
"""

def _looks_like_url(s: str) -> bool:
    return s.startswith(("http://", "https://"))


def _looks_like_oci(s: str) -> bool:
    # ghcr.io/owner/repo:tag  or  registry:5000/a/b@sha256:...
    return ("/" in s and (":" in s.split("/")[-1] or "@sha256:" in s)) or s.startswith("ghcr.io/")


async def _pull(child: AsyncChild, path: str) -> bytes:
    """Read a SMALL file from the runner over the agent (base64 through one BASH job, so it works the
    same on Windows/Git Bash as on linux/mac)."""
    res = await child.run(script=f'base64 -w0 {shlex.quote(path)}', lang="bash", timeout=120)
    if not res.ok:
        raise RuntimeError(f"read {path}: exit {res.exit}")
    return base64.b64decode(res.text.strip())


def _targets_from_env() -> str | list[str]:
    """The dispatch target(s) from GHA_TARGETS (set by the workflow `targets` input), comma-separated.
    Empty / unset -> "all"."""
    raw = (__import__("os").environ.get("GHA_TARGETS") or "").strip()
    if not raw:
        return "all"
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    return parts[0] if len(parts) == 1 else parts


async def _plan_run(self: Plan, orch: AsyncOrchestrator, targets=None, no_deps=None, debug=None, **sched_kw) -> dict[str, TaskRun]:
    """Run the Plan. `targets` picks a run set; when omitted it comes from GHA_TARGETS (the workflow's
    `targets` input), falling back to "all". `no_deps=None` lets a no_deps PRESET decide; True/False
    forces smoke-only on/off. `debug=None` reads GHA_DEBUG from the environment (the workflow's `debug`
    input); True keeps a FAILED task's runner alive and idle for inspection."""
    if targets is None:
        targets = _targets_from_env()
    if debug is None:
        debug = (__import__("os").environ.get("GHA_DEBUG") or "").strip().lower() in ("1", "true", "yes")
    return await Scheduler(orch, debug=bool(debug), **sched_kw).run(self, targets=targets, no_deps=no_deps)


Plan.run = _plan_run  # type: ignore[attr-defined]
