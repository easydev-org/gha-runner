// gha-runner's OWN CI — written as an easy-action-engine plan (this repo used to have no ci at all).
// It is the same dogfood pattern as easy-action-engine's own `ci.ts`: the orchestrator factory now
// checks itself with the engine it ships. Driven by .github/workflows/ci.yml with `entry: ci.ts`.
//
// Tasks:
//   lint       — python syntax check of the SDK (compileall)
//   test-linux — the SDK's own plan tests (gharunner.test_plan), pure-python, no runner needed
//   test-macos — the same suite on macOS (the factory targets mac too)
import { plan, core, python } from "easy-action-engine";

export default plan("gha-runner")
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

  .guest("test-linux")
    .build()
      .step(core.checkout({ repo: "easydev-org/gha-runner", ref: "main" }))
      // the SDK is pure python; its plan tests run with no runner (FakeChild), so plain python3 is enough
      .step(python.script({
        code: "import sys; sys.path.insert(0, 'sdk'); import gharunner.test_plan as t; t.main()",
      }))

  .guest("test-macos", "macos-latest")
    .build()
      .step(core.checkout({ repo: "easydev-org/gha-runner", ref: "main" }))
      .step(python.script({
        code: "import sys; sys.path.insert(0, 'sdk'); import gharunner.test_plan as t; t.main()",
      }))

  .preset("fast", ["lint", "test-linux"])
  .preset("test", ["lint", "test-linux", "test-macos"])
  .preset("all", ["lint", "test-linux", "test-macos"]);
