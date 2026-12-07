"""Self-contained tests for the plan/scheduler abstraction (run: python -m gharunner.test_plan)."""
import asyncio
from gharunner import JobResult
from gharunner.plan import Plan, Task, Scheduler


class FakeChild:
    def __init__(self, os, jobname, fail_times=0):
        self.os, self.jobname, self.target = os, jobname, os
        self.fail_times = fail_times
        self.calls = 0
    async def wait_ready(self, timeout=300): return self
    async def put_workspace(self, ws, dest=""): return len(ws)
    async def run(self, **kw):
        self.calls += 1
        await asyncio.sleep(0.02)
        if self.calls <= self.fail_times:
            return JobResult(exit=1, error="boom")
        return JobResult(exit=0, results=[kw.get("shell") or kw.get("script") or ""])
    async def finish(self): pass
    async def cancel(self): pass


class FakeOrch:
    def __init__(self, fail_times=0):
        self.n = 0; self.spawned = []; self.fail_times = fail_times
    async def spawn(self, os):
        self.n += 1; name = f"r{self.n}"
        self.spawned.append((os, name))
        return FakeChild(os, name, self.fail_times)


def test_topology():
    p = (Plan()
         .add(Task("a", os="linux", shell="x"))
         .add(Task("b", os="linux", shell="x"))
         .add(Task("c", os="linux", shell="x", needs=("a",)))
         .add(Task("d", os="linux", shell="x", needs=("a", "b"))))
    p.validate()
    assert p.levels() == [["a", "b"], ["c", "d"]]
    assert p.critical_path() in (["a", "c"], ["a", "d"], ["b", "d"])


async def test_reuse_and_release():
    o = FakeOrch()
    p = (Plan()
         .add(Task("a", os="ubuntu-latest", shell="a"))
         .add(Task("b", os="ubuntu-latest", shell="b", needs=("a",)))
         .add(Task("c", os="ubuntu-latest", shell="c", needs=("b",))))
    s = Scheduler(o, idle_timeout=60, keep_warm=False)
    res = await s.run(p)
    assert all(r.ok for r in res.values())
    # all three on the same OS should reuse ONE runner (sequential deps)
    assert len(o.spawned) == 1, o.spawned
    # and at the end it is finished (not left running)
    assert all(r.state == "dead" for r in s.runners)


async def test_parallel_uses_multiple():
    o = FakeOrch()
    p = Plan()
    for i in range(4):
        p.add(Task(f"t{i}", os="ubuntu-latest", shell=f"echo {i}"))
    s = Scheduler(o, max_per_os=8)
    res = await s.run(p)
    assert all(r.ok for r in res.values())
    # 4 independent tasks run in parallel -> more than one runner is spawned
    assert len(o.spawned) >= 2


async def test_retry():
    o = FakeOrch(fail_times=2)          # every runner fails its first 2 calls
    p = Plan().add(Task("flaky", os="ubuntu-latest", shell="x", retries=2))
    s = Scheduler(o)
    res = await s.run(p)
    assert res["flaky"].ok and res["flaky"].attempts == 3, res["flaky"]


def main():
    test_topology()
    asyncio.run(test_reuse_and_release())
    asyncio.run(test_parallel_uses_multiple())
    asyncio.run(test_retry())
    print("plan tests OK")


if __name__ == "__main__":
    main()
