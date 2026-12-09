// gha-runner's OWN CI — written as an easy-action-engine plan. The factory checks itself with the engine
// it ships. Driven by .github/workflows/ci.yml with `entry: ci.ts` (the orchestrator's `.ts` path).
//
// Linux only: every step / task targets ubuntu-26.04 (and ubuntu-26.04-arm for the arm build), because
// the engine's steps are Linux-only by design. The SDK is pure python, so the plan test needs nothing else.
import { plan, core, python, runIfOrchestrated } from "easy-action-engine";

const p = plan("gha-runner")
  .guest("lint")
    .build()
      .step(core.checkout({ repo: "easydev-org/gha-runner", ref: "main" }))
      .step(python.script({
        code: [
          "import compileall, sys",
          "ok = compileall.compile_dir('sdk', quiet=1)",
          "sys.exit(0 if ok else 1)",
        ].join("\n"),
      }))

  .guest("test", "ubuntu-26.04")
    .build()
      .step(core.checkout({ repo: "easydev-org/gha-runner", ref: "main" }))
      // the SDK is pure python; its plan tests run with no runner (FakeChild), so plain python3 is enough
      .step(python.script({
        code: "import sys; sys.path.insert(0, 'sdk'); import gharunner.test_plan as t; t.main()",
      }))

  .guest("test-arm", "ubuntu-26.04-arm")
    .build()
      .step(core.checkout({ repo: "easydev-org/gha-runner", ref: "main" }))
      .step(python.script({
        code: "import sys; sys.path.insert(0, 'sdk'); import gharunner.test_plan as t; t.main()",
      }))

  .preset("fast", ["lint", "test"])
  .preset("test", ["lint", "test", "test-arm"])
  .preset("all", ["lint", "test", "test-arm"]);

export default p;

// Drive the plan under the orchestrator (GHA_CONTROL set); no-op for check/plan/local.
await runIfOrchestrated(p);
