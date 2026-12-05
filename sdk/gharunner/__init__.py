"""gharunner - drive the gha-runner orchestration daemon (orchd) from Python.

The daemon owns the relay + cloudflared tunnel + GitHub dispatch; this SDK is a thin HTTP client over
its loopback control API. You spawn child runners, wait for them, run staged jobs on each, collect the
files they produce, and cancel them - all in Python.

    from gharunner import Orchestrator

    with Orchestrator.from_env() as o:            # finds GHA_CONTROL printed by orchd
        ubuntu  = o.spawn("ubuntu-latest")
        windows = o.spawn("windows-latest")
        ubuntu.wait_ready()
        windows.wait_ready()

        # phase 1 everywhere
        o.run(ubuntu,  script=PHASE1)
        o.run(windows, script=PHASE1)

        # phase 2 on ubuntu, only after windows' phase 1 finished
        res = o.run(ubuntu, script=PHASE2, args=["windows-ok"])

        for a in res.artifacts:
            print(a.local, a.bytes, a.sha256)

        o.cancel_all()                            # release every runner now
"""
from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from dataclasses import dataclass, field


class OrchError(RuntimeError):
    pass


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
    local: str
    bytes: int
    sha256: str


@dataclass
class JobResult:
    job_id: str = ""
    exit: int = 0
    output: list[str] = field(default_factory=list)
    results: list[str] = field(default_factory=list)
    stages: list[str] = field(default_factory=list)
    artifacts: list[Artifact] = field(default_factory=list)
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.error == "" and self.exit == 0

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
            error=d.get("error", ""),
        )


class Orchestrator:
    def __init__(self, control_url: str):
        self.control = control_url.rstrip("/")

    @classmethod
    def from_env(cls) -> "Orchestrator":
        url = os.environ.get("GHA_CONTROL")
        if not url:
            raise OrchError("GHA_CONTROL is not set; run this where orchd printed it")
        return cls(url)

    def __enter__(self) -> "Orchestrator":
        return self

    def __exit__(self, *exc):
        # Best effort: never leave runners behind.
        try:
            self.cancel_all()
        except Exception:
            pass

    # ---- control API ------------------------------------------------------------------

    def _post(self, path: str, query: dict | None = None, body: dict | None = None) -> dict:
        url = self.control + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method="POST",
                                     headers={"Content-Type": "application/json"})
        return _read(req)

    def _get(self, path: str, query: dict | None = None):
        url = self.control + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        return _read(urllib.request.Request(url, method="GET"))

    def info(self) -> dict:
        return self._get("/info")

    def agents(self) -> list[dict]:
        return self._get("/agents")

    # ---- the orchestration primitives -------------------------------------------------

    def spawn(self, target: str) -> Child:
        """Dispatch one child runner for a label (e.g. 'ubuntu-latest'). Returns immediately."""
        return Child.from_dict(self._post("/spawn", {"target": target}))

    def wait_ready(self, child: Child, timeout: int = 300) -> Child:
        """Block until the child's agent is online."""
        self._post("/wait", {"jobname": child.jobname, "timeout": str(timeout)})
        return child

    def run(self, child: Child, *, shell: str = "", script: str = "", lang: str = "python3",
            args: list[str] | None = None, timeout: int = 600) -> JobResult:
        """Run a shell line OR a whole script on the child, wait for it, collect its artifacts."""
        body = {"shell": shell, "script": script, "lang": lang,
                "args": args or [], "timeout": timeout}
        return JobResult.from_dict(self._post("/run", {"jobname": child.jobname}, body))

    def cancel(self, child: Child) -> None:
        """Cancel the child's GitHub run (release the runner now)."""
        self._post("/cancel", {"jobname": child.jobname})

    def cancel_all(self) -> None:
        self._post("/cancel_all")

    # ---- a dependency helper: run after others' phase finished -------------------------

    def run_after(self, child: Child, *, deps: list["Child"], **kwargs) -> JobResult:
        """Run on `child` only once every dep is ready (a simple barrier - real DAGs are built on this)."""
        for d in deps:
            self.wait_ready(d)
        return self.run(child, **kwargs)


def _read(req: urllib.request.Request) -> dict:
    try:
        with urllib.request.urlopen(req, timeout=3600) as r:
            body = r.read()
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        raise OrchError(f"{e.code}: {e.read().decode(errors='replace')}") from None
