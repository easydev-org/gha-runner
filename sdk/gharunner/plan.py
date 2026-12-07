"""Declarative orchestration on top of the gharunner SDK — a strict three-layer model.

There is no "just run a script" any more. Everything is described with three objects:

  Job    - the ONLY executable unit. Exactly one of `shell` / `script`, plus cwd/env/args, a timeout and
           retries. `needs` orders it against other JOBS in the SAME Task. A Job == one agent `job`.

  Task   - what ONE runner does: a set of Jobs, a target `os`, an optional Workspace, and `needs`
           against other TASKS. All of a Task's Jobs run on the SAME runner. Jobs with no unmet `needs`
           run in PARALLEL on that one runner (the engine runs many jobs concurrently on one agent);
           Job-level `needs` are honoured automatically.

  Plan   - a DAG of Tasks (cross-runner). The Scheduler runs ready Tasks in parallel, one runner per
           Task, reusing an idle runner of the same OS for later Tasks, and releasing idle runners.

So the vocabulary is now unambiguous:
  runner  ->  runs a Task  ->  which runs several Jobs (a Job is the observable unit, = one agent job).

`gharunner.plan.Job` is also the plugin point: the SDK never runs anything that is not a Job.
"""
from __future__ import annotations

import asyncio
import shlex
import time
from dataclasses import dataclass, field

from . import AsyncChild, AsyncOrchestrator, JobResult, Workspace


# ============================ Job (one action, the only executable unit) ============================

# Every Job is ONE action, chosen by `kind`. docker, image pulls, and file transfer are Jobs too - not
# loose methods. `needs` orders Jobs inside a Task; no-dependency Jobs run in parallel on the runner.
#
#   kind="shell"          run=<shell line>
#   kind="script"         script=<src> lang=python3
#   kind="compose"        dir=<dir> build=True detach=True   (docker compose up / down)
#   kind="image"          ref=ghcr.io/... | alpine:3.20        (docker pull)
#   kind="download"       url=<url> dest=<path>                (fetch a URL to a file on the runner)
#   kind="write"          path=<path> content=<str|bytes> mode=0o644   (write one file)
#   kind="pull_oci"       ref=<oci ref> dest=<dir>             (pull a big artifact from ghcr, no oras)
#   kind="push_oci"       path=<file> ref=<oci ref> token_env=GH_TOKEN (push a big file to ghcr)
#   kind="push_release"   path=<file> tag=<tag> [repo=<org/repo>]      (upload to a GitHub release)
#   kind="pull_release"   repo=<org/repo> tag=<tag> name=<asset> dest=<path>

@dataclass
class Job:
    """One action on a runner. `kind` picks WHAT; the rest are that kind's parameters."""

    name: str
    kind: str = "shell"
    # shell / script
    shell: str = ""
    script: str = ""
    lang: str = "python3"
    args: tuple[str, ...] = ()
    cwd: str = ""
    env: dict[str, str] = field(default_factory=dict)
    # compose
    dir: str = ""
    build: bool = True
    detach: bool = True
    # image
    image: str = ""
    # download / write / pull_*
    url: str = ""
    dest: str = ""
    path: str = ""
    content: str | bytes = ""
    mode: int = 0o644
    # oci / release
    ref: str = ""
    token_env: str = "GH_TOKEN"
    token: str = ""             # optional literal token (else read from env on the runner via token_env)
    tag: str = ""
    repo: str = ""
    asset: str = ""
    # ordering / retry
    needs: tuple[str, ...] = ()     # other JOBS in the same Task
    timeout: int = 900
    retries: int = 0

    KINDS = ("shell", "script", "compose", "image", "download", "write",
             "pull_oci", "push_oci", "push_release", "pull_release")

    def validate(self) -> None:
        if not self.name:
            raise ValueError("job needs a name")
        if self.kind not in self.KINDS:
            raise ValueError(f"job {self.name!r}: unknown kind {self.kind!r} (want one of {self.KINDS})")
        need = {
            "shell": self.shell, "script": self.script, "compose": self.dir,
            "image": self.image, "download": self.url, "write": self.path,
            "pull_oci": self.ref, "push_oci": self.path and self.ref,
            "push_release": self.path and self.tag, "pull_release": self.tag,
        }[self.kind]
        if not need:
            raise ValueError(f"job {self.name!r} (kind={self.kind}): missing required field")


# ============================ Task (what ONE runner does) ============================
# ============================ Task (what ONE runner does) ============================

@dataclass
class Task:
    """What one runner does: a DAG of Jobs on a single OS, plus a Workspace and cross-task `needs`."""

    name: str
    os: str = "ubuntu-latest"
    jobs: tuple[Job, ...] = ()
    workspace: Workspace | None = None
    workspace_dest: str = ""
    needs: tuple[str, ...] = ()     # other TASKS in the Plan
    fails_fast: bool = True         # stop remaining jobs of this task when one fails

    def __post_init__(self):
        if not self.jobs:
            raise ValueError(f"task {self.name!r}: must contain at least one Job "
                             "(a Task is no longer allowed to run a bare script)")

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
        self.job_order()  # cycle check

    def job_order(self) -> list[str]:
        order, seen, stack = [], set(), set()
        jobs = {j.name: j for j in self.jobs}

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
        """Parallel job waves inside this task (jobs in a wave can run together on the runner)."""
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
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.error == "" and all(j.ok for j in self.jobs.values())


# ============================ Plan (DAG of Tasks) ============================

class Plan:
    def __init__(self, tasks: list[Task] | None = None):
        self._tasks: dict[str, Task] = {}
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


# ============================ Runner (live handle) ============================

@dataclass
class Runner:
    child: AsyncChild
    os: str
    state: str = "ready"          # spawning | ready | busy | idle | dead
    last_active: float = field(default_factory=time.monotonic)
    tasks: int = 0
    workspace: Workspace | None = None


# ============================ Scheduler ============================

class Scheduler:
    """Runs a Plan: one runner per Task, reuse idle runners per OS, parallel jobs inside a Task,
    Job/Task `needs` honoured, idle runners auto-released (finish -> job success)."""

    def __init__(self, orch: AsyncOrchestrator, *, idle_timeout: float = 120.0,
                 max_per_os: int = 8, keep_warm: bool = False):
        self.o = orch
        self.idle_timeout = idle_timeout
        self.max_per_os = max_per_os
        self.keep_warm = keep_warm
        self._idle: dict[str, list[Runner]] = {}
        self._live: dict[str, int] = {}
        self.runners: list[Runner] = []
        self.results: dict[str, TaskRun] = {}

    async def _acquire(self, os_name: str) -> Runner:
        pool = self._idle.get(os_name, [])
        if pool:
            r = pool.pop()
            r.state, r.last_active = "busy", time.monotonic()
            return r
        while self._live.get(os_name, 0) >= self.max_per_os:
            await asyncio.sleep(0.2)
            pool = self._idle.get(os_name, [])
            if pool:
                r = pool.pop()
                r.state, r.last_active = "busy", time.monotonic()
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
        for os_name, pool in list(self._idle.items()):
            for r in list(pool):
                if now - r.last_active > self.idle_timeout:
                    await self._finish(r)

    async def _dispatch(self, r: Runner, j: Job) -> JobResult:
        """Turn one Job (by kind) into a call on the child. This is the ONE place kinds are handled."""
        c = r.child
        k = j.kind
        if k == "shell":
            return await c.run(shell=j.shell, cwd=j.cwd, env=j.env, timeout=j.timeout)
        if k == "script":
            return await c.run(script=j.script, lang=j.lang, args=list(j.args),
                               cwd=j.cwd, env=j.env, timeout=j.timeout)
        if k == "compose":
            if not j.build and not j.detach:  # noqa: SIM108 - explicit
                return await c.docker_compose_down(j.dir, timeout=j.timeout)
            return await c.docker_compose_up(j.dir, build=j.build, detach=j.detach, timeout=j.timeout)
        if k == "image":
            return await c.pull_image(j.image, timeout=j.timeout)
        if k == "download":
            return await c.download(j.url, j.dest, timeout=j.timeout)
        if k == "write":
            import base64 as _b64
            data = j.content.encode() if isinstance(j.content, str) else j.content
            # write through a tiny shell so it uses the same job/exit-code path as everything else
            b64 = _b64.b64encode(data).decode()
            cmd = (f'mkdir -p "$(dirname {shlex.quote(j.path)})" && '
                   f'printf %s {shlex.quote(b64)} | base64 -d > {shlex.quote(j.path)}')
            return await c.run(shell=cmd, timeout=j.timeout)
        if k == "pull_oci":
            return await c.pull_oci(j.ref, j.dest, token=j.token, timeout=j.timeout)
        if k == "push_oci":
            return await c.push_oci(j.path, j.ref, token=j.token, timeout=j.timeout)
        if k == "push_release":
            return await c.push_release(j.path, j.tag, repo=j.repo, timeout=j.timeout)
        if k == "pull_release":
            return await c.pull_release(j.repo, j.tag, j.asset, j.dest, timeout=j.timeout)
        raise ValueError(f"unhandled kind {k!r}")

    async def _run_job(self, r: Runner, j: Job, jobname: str) -> JobRun:
        jr = JobRun(job=j.name, jobname=jobname)
        for attempt in range(1, j.retries + 2):
            jr.attempts = attempt
            try:
                jr.result = await self._dispatch(r, j)
                if jr.result.ok:
                    jr.error = ""
                    return jr
                jr.error = f"exit {jr.result.exit}"
            except Exception as e:  # noqa: BLE001
                jr.error = str(e)
            if attempt <= j.retries:
                await asyncio.sleep(min(2 ** attempt, 30))
        return jr

    async def _run_task(self, r: Runner, t: Task) -> TaskRun:
        tr = TaskRun(task=t.name, os=t.os, jobname=r.child.jobname)
        if t.workspace is not None and r.workspace is not t.workspace:
            try:
                await r.child.put_workspace(t.workspace, dest=t.workspace_dest)
                r.workspace = t.workspace
            except Exception as e:  # noqa: BLE001
                tr.error = f"workspace: {e}"
                return tr

        jobs = {j.name: j for j in t.jobs}
        pending = set(jobs)
        inflight: dict[str, asyncio.Task] = {}
        failed: set[str] = set()

        def ready_jobs() -> list[Job]:
            return [j for n, j in jobs.items()
                    if n in pending and all(d in tr.jobs for d in j.needs)]

        while pending or inflight:
            if t.fails_fast and failed:
                # mark the rest as skipped
                for n in list(pending):
                    tr.jobs[n] = JobRun(job=n, jobname=r.child.jobname, error="skipped (task failed)")
                pending.clear()
                break
            for j in ready_jobs():
                if j.name in pending:
                    pending.discard(j.name)
                    inflight[j.name] = asyncio.create_task(self._run_job(r, j, r.child.jobname))
            if not inflight:
                for n in pending:
                    tr.jobs[n] = JobRun(job=n, jobname=r.child.jobname, error="unreachable: unmet job needs")
                pending.clear()
                break
            done, _ = await asyncio.wait(inflight.values(), return_when=asyncio.FIRST_COMPLETED)
            for name, fut in list(inflight.items()):
                if fut in done:
                    jr = fut.result()
                    tr.jobs[name] = jr
                    r.tasks += 0  # jobs counted below
                    if not jr.ok and t.fails_fast:
                        failed.add(name)
                    del inflight[name]
            r.tasks += 0
        r.tasks += 1
        r.last_active = time.monotonic()
        return tr

    async def run(self, plan: Plan) -> dict[str, TaskRun]:
        plan.validate()
        pending = set(plan.names())
        inflight: dict[str, asyncio.Task] = {}

        async def run_one(t: Task):
            r = await self._acquire(t.os)
            try:
                return await self._run_task(r, t)
            finally:
                self._release(r)

        while pending or inflight:
            for t in plan.ready(set(self.results)):
                if t.name in pending:
                    pending.discard(t.name)
                    inflight[t.name] = asyncio.create_task(run_one(t))
            if not inflight:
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


async def _plan_run(self: Plan, orch: AsyncOrchestrator, **sched_kw) -> dict[str, TaskRun]:
    return await Scheduler(orch, **sched_kw).run(self)


Plan.run = _plan_run  # type: ignore[attr-defined]
