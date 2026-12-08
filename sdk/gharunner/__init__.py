"""gharunner - drive the gha-runner orchestration daemon (orchd) from Python.

The daemon (orchd) owns the relay + tunnel + GitHub dispatch; this SDK is a thin client over its
loopback control API. It has a SYNC API (``Orchestrator``) and a NATIVE ASYNC API
(``AsyncOrchestrator``) with the same primitives.

Primitives: spawn a child runner, wait for it, put a WORKSPACE (a whole folder: scripts, compose.yaml,
configs), run a job (shell / whole script / docker compose up), pull artifacts back over the agent,
and cancel children (release runners).

    import asyncio
import functools
    from gharunner import AsyncOrchestrator, Workspace

    async def main():
        async with AsyncOrchestrator.from_env() as o:
            ws = Workspace.from_dir("ci", include=["*.py", "compose.yaml", "docker/*"])
            cs = await asyncio.gather(*[o.spawn(t) for t in
                                        ["ubuntu-latest", "windows-latest", "macos-latest"]])
            await asyncio.gather(*[c.wait_ready() for c in cs])
            # each runner runs the SAME workspace; a different script per runner is just run(...) per child
            for c in cs:
                await c.put_workspace(ws)                 # uploads the folder to the runner
                res = await c.run(shell="docker compose up --abort-on-container-exit", cwd="ci")
                print(c.target, res.exit, [a.local for a in res.artifacts])
            await o.cancel_all()

    asyncio.run(main())

Docker and registries are just commands run on the child through the same agent:
  - ``await child.docker_compose_up(dir)``          -> ``docker compose up -d --build`` in that dir
  - ``await child.download_ghcr_image(ref)``         -> ``docker pull ghcr.io/...``
  - ``await child.download_release(url, dest)``      -> ``curl -fsSL <url> -o <dest>``
  - artifacts the job declares (``artifact: <path>``) come back over the agent.
"""
from __future__ import annotations

import asyncio
import functools
import base64
import io
import json
import os
import shlex
import tarfile
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from fnmatch import fnmatch


class OrchError(RuntimeError):
    pass


# ============================ data types ============================

@dataclass
class Child:
    jobname: str
    target: str
    run_id: int = 0

    @classmethod
    def from_dict(cls, d: dict) -> "Child":
        return cls(jobname=d["jobname"], target=d.get("target", ""), run_id=d.get("run_id", 0))


@dataclass
class Artifact:
    remote: str
    local: str = ""
    bytes: int = 0
    sha256: str = ""
    skipped: bool = False   # too big for the relay; push to ghcr/a release instead
    note: str = ""


@dataclass
class JobResult:
    job_id: str = ""
    exit: int = 0
    output: list[str] = field(default_factory=list)
    results: list[str] = field(default_factory=list)
    stages: list[str] = field(default_factory=list)
    artifacts: list[Artifact] = field(default_factory=list)  # small files pulled over the relay
    uploaded: list[str] = field(default_factory=list)        # large files the job pushed (ghcr/release)
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.error == "" and self.exit == 0

    @property
    def text(self) -> str:
        return "\n".join(self.output)

    @classmethod
    def from_dict(cls, d: dict) -> "JobResult":
        r = d.get("result") or d
        arts = [Artifact(**a) for a in (r.get("artifacts") or [])]
        return cls(
            job_id=r.get("job_id", ""),
            exit=r.get("exit", 0),
            output=r.get("output") or [],
            results=r.get("results") or [],
            stages=r.get("stages") or [],
            artifacts=arts,
            uploaded=r.get("uploaded") or [],
            error=d.get("error", ""),
        )


# ============================ workspace (a folder) ============================

class Workspace:
    """A folder to send to a runner: a run script plus compose.yaml, configs, data - anything.

    Build it from a directory (with glob includes/excludes) or from an in-memory mapping. It is uploaded
    with ``child.put_workspace(ws, dest="...")`` which writes each file under ``dest`` on the runner.
    """

    def __init__(self, files: dict[str, bytes], root: str = ""):
        self.files = files          # path (relative) -> bytes
        self.root = root            # the name of the top directory (for messages)

    @classmethod
    def from_dir(cls, path: str, include: list[str] | None = None,
                 exclude: list[str] | None = None) -> "Workspace":
        include = include or ["**/*"]
        exclude = exclude or ["**/.git/**", "**/__pycache__/**", "**/node_modules/**", "**/.venv/**"]
        files: dict[str, bytes] = {}
        path = os.path.abspath(path)
        for base, _dirs, names in os.walk(path):
            for n in names:
                full = os.path.join(base, n)
                rel = os.path.relpath(full, path).replace(os.sep, "/")
                if not _match_any(rel, include):
                    continue
                if _match_any(rel, exclude):
                    continue
                with open(full, "rb") as f:
                    files[rel] = f.read()
        return cls(files, root=os.path.basename(path))

    @classmethod
    def from_mapping(cls, files: dict[str, str | bytes]) -> "Workspace":
        out = {k: (v.encode() if isinstance(v, str) else v) for k, v in files.items()}
        return cls(out)

    def __len__(self) -> int:
        return len(self.files)

    def tarball(self) -> bytes:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as t:
            for rel, data in self.files.items():
                info = tarfile.TarInfo(name=rel)
                info.size = len(data)
                info.mode = 0o755 if rel.endswith((".sh", ".py")) else 0o644
                t.addfile(info, io.BytesIO(data))
        return buf.getvalue()

    def as_b64_map(self) -> dict[str, str]:
        return {k: base64.b64encode(v).decode() for k, v in self.files.items()}


def _match_any(rel: str, patterns: list[str]) -> bool:
    """fnmatch with a tiny '**/' nicety: '**/*.py' also matches a top-level 'a.py'."""
    for pat in patterns:
        if fnmatch(rel, pat):
            return True
        if pat.startswith("**/") and fnmatch(rel, pat[3:]):
            return True
        if pat.startswith("**/" ) and pat.endswith("/**") and rel.startswith(pat[3:-3]):
            return True
    return False


# ============================ shared transport ============================

def _url(control: str, path: str, query: dict | None) -> str:
    u = control.rstrip("/") + path
    if query:
        u += "?" + urllib.parse.urlencode(query)
    return u


def _read(req: urllib.request.Request, timeout: float = 3600) -> dict:
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read()
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        raise OrchError(f"{e.code}: {e.read().decode(errors='replace')}") from None


class _Transport:
    """Synchronous HTTP to orchd's control API. Shared by the sync and async front-ends."""

    def __init__(self, control_url: str):
        self.control = control_url.rstrip("/")

    def post(self, path: str, query: dict | None = None, body: dict | None = None,
             timeout: float = 3600) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(_url(self.control, path, query), data=data, method="POST",
                                     headers={"Content-Type": "application/json"})
        return _read(req, timeout=timeout)

    def get(self, path: str, query: dict | None = None):
        return _read(urllib.request.Request(_url(self.control, path, query), method="GET"))


# ============================ SYNC API ============================

class Orchestrator:
    def __init__(self, control_url: str, *, cleanup_on_exit: bool = False):
        self._t = _Transport(control_url)
        self._cleanup = cleanup_on_exit

    @classmethod
    def from_env(cls) -> "Orchestrator":
        url = os.environ.get("GHA_CONTROL")
        if not url:
            raise OrchError("GHA_CONTROL is not set; run this where orchd printed it")
        return cls(url)

    def __enter__(self): return self
    def __exit__(self, *exc):
        # Do NOT cancel by default: a finished child must be allowed to register its clean exit, or it
        # becomes 'cancelled'. Callers finish/cancel explicitly; opt in with cleanup_on_exit=True.
        if self._cleanup:
            try:
                self.cancel_all()
            except Exception:
                pass

    # control
    def info(self) -> dict: return self._t.get("/info")
    def agents(self) -> list[dict]: return self._t.get("/agents")

    def spawn(self, target: str) -> Child:
        return Child.from_dict(self._t.post("/spawn", {"target": target}))

    def wait_ready(self, child: Child, timeout: int = 300) -> Child:
        self._t.post("/wait", {"jobname": child.jobname, "timeout": str(timeout)})
        return child

    def put_workspace(self, child: Child, ws: Workspace, dest: str = "") -> int:
        """Upload a whole folder to the child. Files land under `dest` (default: the child's root).

        Sent in BATCHES, not one giant JSON: a full source tree is hundreds of files and tens of
        MB of base64, and a single multi-MB /put that straddles a ws write can drop the connection
        (measured: 'websocket: close 1006' on a ~280-file tree). Each batch is bounded by count and
        by total base64 bytes so no single request is huge.
        """
        pending: dict[str, str] = {}
        pending_bytes = 0
        written = 0
        # ~4 MiB of base64 per batch (~3 MiB of raw), and a hard file-count cap.
        MAX_BYTES = 4 << 20
        MAX_FILES = 200

        def flush():
            nonlocal pending, pending_bytes, written
            if not pending:
                return
            r = self._t.post("/put", {"jobname": child.jobname}, {"files": pending})
            written += r.get("written", 0)
            pending = {}
            pending_bytes = 0

        for rel, data in ws.files.items():
            path = f"{dest.rstrip('/')}/{rel}" if dest else rel
            b64 = base64.b64encode(data).decode()
            if pending and (pending_bytes + len(b64) > MAX_BYTES or len(pending) >= MAX_FILES):
                flush()
            pending[path] = b64
            pending_bytes += len(b64)
        flush()
        return written

    def run(self, child: Child, *, shell: str = "", script: str = "", lang: str = "python3",
            argv: list[str] | None = None, args: list[str] | None = None, cwd: str = "",
            env: dict | None = None, timeout: int = 600) -> JobResult:
        body = {"shell": shell, "script": script, "lang": lang, "argv": argv or [],
                "args": args or [], "cwd": cwd,
                "env": [f"{k}={v}" for k, v in (env or {}).items()], "timeout": timeout}
        return JobResult.from_dict(self._t.post("/run", {"jobname": child.jobname}, body))

    def probe(self, child: Child) -> dict:
        """Measure the runner's capabilities (os/arch/python/node/docker/kvm/mem/disk) on the agent."""
        return self._t.post("/probe", {"jobname": child.jobname})

    def _python_lang(self, child: Child) -> str:
        """The agentkit lang name for this child's python: "python3" or "python" (Windows). Cached."""
        if not hasattr(self, "_pylang"):
            self._pylang = {}
        if child.jobname not in self._pylang:
            try:
                self._pylang[child.jobname] = self.probe(child).get("python_lang") or "python3"
            except Exception:
                self._pylang[child.jobname] = "python3"
        return self._pylang[child.jobname]

    def finish(self, child: Child) -> None:
        """Ask the child's agent to exit cleanly (0) so its GitHub run ends SUCCESS, not cancelled."""
        # BOUNDED: the agent may already be gone (child self-exited); an unbounded dial would hang
        # the whole scheduler (MEASURED: nixos prepare ok -> smoke never dispatched because
        # _finish blocked). 30s then give up; _finish() still marks the runner dead.
        self._t.post("/finish", {"jobname": child.jobname}, timeout=30)

    def run_after(self, child: Child, deps: list[Child] | None = None, **kw) -> JobResult:
        """Run on `child`. `deps` are used only as a documentation/guard barrier: they are assumed to
        have been awaited already (their results collected). We wait for `child` itself and run.

        (A dep that already finished has exited, so re-waiting it would hang; the dependency order is
        the caller's control flow - you awaited each dep's run before calling this.)"""
        self.wait_ready(child, timeout=kw.pop("ready_timeout", 300))
        return self.run(child, **kw)

    def cancel(self, child: Child) -> None:
        self._t.post("/cancel", {"jobname": child.jobname}, timeout=30)

    def set_state(self, child: Child, state: str) -> None:
        """Set the child's registry state in the relay: "running" | "idle". "idle" marks a debug-held
        failed runner (or a sandbox) so `ghactrl-cli ps` shows it and it stays drivable."""
        self._t.post("/state", {"jobname": child.jobname, "state": state}, timeout=15)

    def cancel_all(self) -> None:
        self._t.post("/cancel_all")

    # ---- docker / registries / releases (thin wrappers, run on the child) ----

    def docker_compose_up(self, child: Child, dir: str, *, build: bool = True,
                          detach: bool = True, timeout: int = 900) -> JobResult:
        up = "docker compose up" + (" -d" if detach else "") + (" --build" if build else "")
        return self.run(child, script=f"set -e\ncd {shlex.quote(dir)} && {up}", lang="bash", timeout=timeout)

    def docker_compose_down(self, child: Child, dir: str, timeout: int = 300) -> JobResult:
        return self.run(child, script=f"set -e\ncd {shlex.quote(dir)} && docker compose down -v", lang="bash", timeout=timeout)

    def pull_image(self, child: Child, image: str, timeout: int = 1200) -> JobResult:
        """Pull an image from any registry (ghcr.io, docker.io, ...)."""
        return self.run(child, script=f"docker pull {shlex.quote(image)}", lang="bash", timeout=timeout)

    def download(self, child: Child, url: str, dest: str, timeout: int = 1200) -> JobResult:
        """Download a URL (a GitHub release asset, a tarball, ...) to dest on the child.

        Authentication for private releases comes from the child's GITHUB_TOKEN if the URL is on
        github.com; a plain public URL needs nothing.
        """
        cmd = (f'set -e\nmkdir -p "$(dirname {shlex.quote(dest)})" && '
               f'curl -fsSL --retry 3 {shlex.quote(url)} -o {shlex.quote(dest)}'
               f' && echo "artifact: $(cd "$(dirname {shlex.quote(dest)})" && pwd)/$(basename {shlex.quote(dest)})"')
        return self.run(child, script=cmd, lang="bash", timeout=timeout)

    # ---- large files: ghcr / OCI (pure-python, no oras) and GitHub releases ----
    #
    # We do NOT shell out to oras. The runner runs `python -m gharunner.oci` (this package, shipped to
    # it) which speaks the OCI Distribution API over httpx with retries. `pip install httpx` once.

    def push_oci(self, child: Child, local_path: str, ref: str, *, token: str,
                 user: str = "x-access-token", timeout: int = 3600) -> JobResult:
        """Push a file FROM the runner to an OCI registry (ghcr) with pure-python retries (no oras).

        `token` is the registry password (a GitHub token for ghcr). The gharunner package must be on the
        runner: pass it in the workspace, or set PYTHONPATH; this helper assumes `python -m gharunner.oci`
        is importable (ship the sdk with put_workspace to e.g. `sdk/` and run with PYTHONPATH=sdk).
        """
        # WHOLE SCRIPT run by the child's own python (no shell, no "python3" hardcode, no $VAR quoting),
        # so it works identically on linux/macOS/Windows. The token comes through env, read inside python.
        src = (f'import os, runpy, sys\n'
               f'sys.argv = ["gharunner.oci", "push", {ref!r}, {local_path!r}, "--user", {user!r}, '
               f'"--password", os.environ["GH_TOKEN"]]\n'
               f'runpy.run_module("gharunner.oci", run_name="__main__")\n')
        return self.run(child, script=src, lang=self._python_lang(child), timeout=timeout,
                        env={"GH_TOKEN": token})

    def pull_oci(self, child: Child, ref: str, dest: str, *, token: str,
                 expect_sha256: str = "", user: str = "x-access-token", timeout: int = 3600) -> JobResult:
        """Pull an OCI artifact ON the runner (into dest) with pure-python retries (no oras)."""
        extra = (f', "--expect-sha256", {expect_sha256!r}' if expect_sha256 else "")
        src = (f'import os, runpy, sys\n'
               f'sys.argv = ["gharunner.oci", "pull", {ref!r}, {dest!r}, "--user", {user!r}, '
               f'"--password", os.environ["GH_TOKEN"]{extra}]\n'
               f'runpy.run_module("gharunner.oci", run_name="__main__")\n')
        return self.run(child, script=src, lang=self._python_lang(child), timeout=timeout,
                        env={"GH_TOKEN": token})

    # ---- GitHub releases (medium files) ----

    def push_release(self, child: Child, local_path: str, tag: str, *, repo: str = "",
                     timeout: int = 1800) -> JobResult:
        """Upload a file from the runner to a GitHub release (created if missing). Medium files.

        Uses `gh release upload`; the runner's GITHUB_TOKEN needs contents:write. Prints
        'uploaded: <repo>/releases/download/<tag>/<name>' for the puller.
        """
        r = repo or "$GITHUB_REPOSITORY"
        name = os.path.basename(local_path)
        cmd = (
            f'set -e\n(gh release view {shlex.quote(tag)} -R {r} >/dev/null 2>&1 || '
            f'gh release create {shlex.quote(tag)} -R {r} --notes "gharunner artifact") && '
            f'gh release upload {shlex.quote(tag)} {shlex.quote(local_path)} -R {r} --clobber'
            f' && echo "uploaded: https://github.com/{r}/releases/download/{tag}/{name}"'
        )
        return self.run(child, script=cmd, lang="bash", timeout=timeout)

    def pull_release(self, child: Child, repo: str, tag: str, name: str, dest: str,
                     timeout: int = 1800) -> JobResult:
        """Download one release asset on the runner."""
        url = f"https://github.com/{repo}/releases/download/{tag}/{name}"
        return self.download(child, url, dest, timeout=timeout)


# ============================ ASYNC API ============================

class AsyncChild:
    """Async view over a Child; every call runs the blocking transport in a thread."""

    def __init__(self, o: "AsyncOrchestrator", c: Child):
        self._o = o
        self._c = c

    @property
    def jobname(self) -> str: return self._c.jobname
    @property
    def target(self) -> str: return self._c.target
    @property
    def run_id(self) -> int: return self._c.run_id
    def __repr__(self) -> str: return f"AsyncChild({self._c!r})"

    async def wait_ready(self, timeout: int = 300) -> "AsyncChild":
        await self._o._run(self._o._sync.wait_ready, self._c, timeout)
        return self

    async def put_workspace(self, ws: Workspace, dest: str = "") -> int:
        return await self._o._run(self._o._sync.put_workspace, self._c, ws, dest)

    async def run(self, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.run(self._c, **kw))

    async def probe(self) -> dict:
        return await self._o._run(self._o._sync.probe, self._c)

    async def docker_compose_up(self, dir: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.docker_compose_up(self._c, dir, **kw))

    async def docker_compose_down(self, dir: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.docker_compose_down(self._c, dir, **kw))

    async def pull_image(self, image: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.pull_image(self._c, image, **kw))

    async def download(self, url: str, dest: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.download(self._c, url, dest, **kw))

    async def push_oci(self, local_path: str, ref: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.push_oci(self._c, local_path, ref, **kw))

    async def pull_oci(self, ref: str, dest: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.pull_oci(self._c, ref, dest, **kw))

    async def push_release(self, local_path: str, tag: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.push_release(self._c, local_path, tag, **kw))

    async def pull_release(self, repo: str, tag: str, name: str, dest: str, **kw) -> JobResult:
        return await self._o._run(lambda: self._o._sync.pull_release(self._c, repo, tag, name, dest, **kw))

    async def finish(self) -> None:
        await self._o._run(self._o._sync.finish, self._c)

    async def cancel(self) -> None:
        await self._o._run(self._o._sync.cancel, self._c)


class AsyncOrchestrator:
    """Native async orchestration. The same primitives as Orchestrator, awaitable."""

    def __init__(self, control_url: str, *, cleanup_on_exit: bool = False):
        self._sync = Orchestrator(control_url, cleanup_on_exit=cleanup_on_exit)

    @classmethod
    def from_env(cls) -> "AsyncOrchestrator":
        return cls(Orchestrator.from_env()._t.control)

    async def __aenter__(self): return self
    async def __aexit__(self, *exc):
        if self._sync._cleanup:
            try:
                await self.cancel_all()
            except Exception:
                pass

    async def _run(self, fn, *a, **kw):
        # Run one blocking control call off the event loop.
        return await asyncio.get_running_loop().run_in_executor(None, functools.partial(fn, *a, **kw))

    async def info(self) -> dict: return await self._run(self._sync.info)
    async def agents(self) -> list[dict]: return await self._run(self._sync.agents)
    async def probe(self, child: "AsyncChild") -> dict:
        return await self._run(self._sync.probe, child._c)

    async def spawn(self, target: str) -> AsyncChild:
        c = await self._run(self._sync.spawn, target)
        return AsyncChild(self, c)

    async def cancel(self, child: AsyncChild) -> None:
        await child.cancel()

    async def cancel_all(self) -> None:
        await self._run(self._sync.cancel_all)


# Declarative layer (kept in a submodule to avoid import cost when unused).
try:
    from .plan import Plan, Task, Job, JobRun, TaskRun, Runner, Scheduler  # noqa: F401
except Exception:  # pragma: no cover
    pass
