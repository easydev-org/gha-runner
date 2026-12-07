"""Declarative orchestration on top of the gharunner SDK.

The low-level SDK (``AsyncOrchestrator`` / ``AsyncChild``) is imperative: spawn, run, finish. On top of
it this module adds a small object model so a whole fan-out is *described* rather than scripted:

  Task        - ONE unit of work: what to run, on which OS, and which other tasks it needs first.
                It is pure data: no runner, no dispatch. Reusable, hashable, testable.

  Plan        - a DAG of Tasks (`Task.needs`). It can validate itself, topologically sort, split into
                parallel WAVES (levels), and compute the critical path. This is the "topology".

  Runner      - a live agent handle with lifecycle state (spawning/ready/busy/idle/dead) and a
                last_active clock, so idle ones can be released automatically.

  Scheduler   - binds Tasks to Runners and executes the Plan: it spawns runners on demand, REUSES an
                idle runner of the same OS for the next ready task, respects `needs`, retries, and
                AUTO-RELEASES (finish()) runners that have been idle longer than `idle_timeout`. At the
                end every runner is finished (their jobs end SUCCESS, not cancelled).

Example::

    from gharunner import AsyncOrchestrator
    from gharunner.plan import Plan, Task

    plan = (
        Plan()
        .add(Task("build-linux", os="ubuntu-latest",  script=BUILD))
        .add(Task("build-mac",   os="macos-latest",   script=BUILD))
        .add(Task("test",        os="ubuntu-latest",  script=TEST, needs=("build-linux",)))
        .add(Task("package",     os="ubuntu-latest",  script=PKG,  needs=("build-linux","build-mac")))
    )
    print(plan.levels())        # [['build-linux','build-mac'], ['test','package']]
    print(plan.critical_path()) # longest dependency chain

    async with AsyncOrchestrator.from_env() as o:
        results = await plan.run(o)          # runs the DAG, reuses & releases runners
        assert results["package"].ok
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

from . import AsyncChild, AsyncOrchestrator, JobResult, Workspace


# ============================ Task (pure data) ============================

@dataclass
class Task:
    """One unit of work. Declarative: WHERE (os), WHAT (script/shell/workspace), and ORDER (needs)."""

    name: str
    os: str = "ubuntu-latest"
    script: str = ""
    shell: str = ""
    lang: str = "python3"
    args: tuple[str, ...] = ()
    workspace: Workspace | None = None
    workspace_dest: str = ""      # where the workspace lands on the runner
    cwd: str = ""
    env: dict[str, str] = field(default_factory=dict)
    needs: tuple[str, ...] = ()
    timeout: int = 900
    retries: int = 0

    def validate(self) -> None:
        if not self.name:
            raise ValueError("task needs a name")
        if not (self.script or self.shell):
            raise ValueError(f"task {self.name!r}: needs script or shell")
        if self.script and self.shell:
            raise ValueError(f"task {self.name!r}: script and shell are mutually exclusive")


# ============================ TaskRun (a result bound to a runner) ============================

@dataclass
class TaskRun:
    task: str
    os: str
    jobname: str
    result: JobResult | None = None
    attempts: int = 0
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.error == "" and self.result is not None and self.result.ok


# ============================ Plan (the DAG / topology) ============================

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
        self.toposort()  # raises on cycles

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
        """Parallel WAVES: tasks in a level have all deps in earlier levels, so they can run together."""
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
        """The longest dependency chain (by task count) — the theoretical floor on wall-clock waves."""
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
        """Tasks not done whose every dependency is done."""
        return [t for n, t in self._tasks.items() if n not in done and all(d in done for d in t.needs)]

    def os_set(self) -> set[str]:
        return {t.os for t in self._tasks.values()}

    def by_os(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for t in self._tasks.values():
            out.setdefault(t.os, []).append(t.name)
        return out

    def unmet(self) -> dict[str, list[str]]:
        """For each task, which dependencies are still missing (useful to explain why nothing runs)."""
        return {t.name: [d for d in t.needs if d not in self._tasks] for t in self._tasks.values()}


# ============================ Runner (a live handle with lifecycle) ============================

@dataclass
class Runner:
    child: AsyncChild
    os: str
    state: str = "ready"          # spawning | ready | busy | idle | dead
    last_active: float = field(default_factory=time.monotonic)
    jobs: int = 0
    workspace: Workspace | None = None  # what is already uploaded to it (avoid re-upload)


# ============================ Scheduler (executes a Plan) ============================

class Scheduler:
    """Executes a Plan on a pool of runners per OS: on-demand spawn, idle reuse, auto-release."""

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
        # respect a soft cap per OS: if at the cap, wait for one to free up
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
            await r.child.finish()      # agent exits 0 -> runner's job ends SUCCESS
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

    async def _execute(self, r: Runner, t: Task) -> TaskRun:
        tr = TaskRun(task=t.name, os=t.os, jobname=r.child.jobname)
        for attempt in range(1, t.retries + 2):
            tr.attempts = attempt
            try:
                if t.workspace is not None and r.workspace is not t.workspace:
                    await r.child.put_workspace(t.workspace, dest=t.workspace_dest)
                    r.workspace = t.workspace
                tr.result = await r.child.run(
                    shell=t.shell, script=t.script, lang=t.lang, args=list(t.args),
                    cwd=t.cwd, env=t.env, timeout=t.timeout,
                )
                r.jobs += 1
                if tr.result.ok:
                    tr.error = ""
                    return tr
                tr.error = f"exit {tr.result.exit}"
            except Exception as e:  # noqa: BLE001
                tr.error = str(e)
            if attempt <= t.retries:
                await asyncio.sleep(min(2 ** attempt, 30))
        return tr

    async def run(self, plan: Plan) -> dict[str, TaskRun]:
        plan.validate()
        pending = set(plan.names())
        inflight: dict[str, asyncio.Task] = {}

        async def run_one(t: Task):
            r = await self._acquire(t.os)
            try:
                return await self._execute(r, t)
            finally:
                self._release(r)

        while pending or inflight:
            for t in plan.ready(set(self.results)):
                if t.name in pending:
                    pending.discard(t.name)
                    inflight[t.name] = asyncio.create_task(run_one(t))
            if not inflight:
                # nothing runnable and nothing inflight -> blocked (should not happen after validate)
                for name in pending:
                    self.results[name] = TaskRun(task=name, os=plan[name].os, jobname="",
                                                 error="unreachable: unmet dependencies")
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


# ============================ convenience: Plan.run ============================

async def _plan_run(self: Plan, orch: AsyncOrchestrator, **sched_kw) -> dict[str, TaskRun]:
    return await Scheduler(orch, **sched_kw).run(self)


Plan.run = _plan_run  # type: ignore[attr-defined]
