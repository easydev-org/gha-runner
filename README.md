# gha-runner

The **runner factory** for the ghactrl model: one org-owned repo that owns ALL the logic for starting
runners, and ONE reusable workflow that every business repo calls - writing only Python.

```
business repo                        gha-runner (this repo)
─────────────                        ──────────────────────
ci.py  (your script)                 run-script.yml
ci.yml ─ uses: .../orchestrate.yml@main ──dispatch──▶  orchestrate job:
           (script contents +            • checkout + build ghactrl's orchestrator
            targets + app token)         • start relay (in-process)
                                         • cloudflared QUICK TUNNEL (public wss://)
                                         • dispatch console-child.yml per OS
                                         • each child's agent dials the tunnel
                                         • drive EACH child the moment it appears
                                         • report + artifact
```

A business repo is just a **coordinator**: it writes Python, calls ONE reusable workflow, and waits. The
reusable workflow checks out the caller's repo, mints the App token, and fans the Python out to child
runners (any OS). Business repos do NOT write actions/checkout or App-token steps - and mixing our
action with native actions is not supported: the reusable workflow is the only entrypoint.

## A business repo needs exactly two files

```
your-repo/
├── ci.py                          # THE orchestration (defines every Task; pick a subset per dispatch)
└── .github/workflows/ci.yml       # ONE reusable-workflow call (path: ., targets: <subset>)
```

See [`examples/business-repo/`](examples/business-repo) for both. The workflow is just:

```yaml
jobs:
  ci:
    uses: easydev-org/gha-runner/.github/workflows/orchestrate.yml@main
    with:
      path: .            # the folder holding ci.py (+ any modules/data it imports)
      targets: all       # which Tasks/Presets to run: all | name | a,b
    secrets: inherit
```

No `actions/checkout`, no `actions/create-github-app-token`, no native actions, and no runner labels in
YAML: the **OSes live in `ci.py`** (`Task(os="ubuntu-latest")`), and `targets` only selects WHICH Tasks to
run on this dispatch. One repo = one `ci.py` defining every Task; trigger a subset by name.

## The token (automatic, no long-lived PAT)

`GITHUB_TOKEN` cannot dispatch to **another** repo, so a token that may write to `gha-runner` is needed.
The reusable workflow uses a **GitHub App** installed once on the org and mints a short-lived token
itself (`actions/create-github-app-token`, scoped to `gha-runner` only) - the business repo never handles
a token. (A fine-grained PAT works too, but an App token
is auto-rotated and preferred.)

One-time setup:
1. Create a GitHub App on the org with **Actions: write** on `gha-runner`; install it.
2. Store `RUNNERS_APP_ID` (a repo/org **variable**) and `RUNNERS_APP_PRIVATE_KEY` (a **secret**) in the
   business repo (or as org-level, shared).

## What lives where

| | business repo | gha-runner |
|---|---|---|
| workflow | `uses: .../orchestrate.yml@main` | `orchestrate.yml`, `run-script.yml`, `console-child.yml` |
| script | `ci.py` (any language the agent runs) | — (received over the agent) |
| relay / tunnel / secret / fan-out | **none** | **all of it** |
| token | app token scoped to gha-runner | own `GITHUB_TOKEN` |

The orchestrator binary, the console action and the agent are built from
[`easydev-org/ghactrl`](https://github.com/easydev-org/ghactrl); this repo wires them into the org's
runner factory.

## Independent children

`ghactrl-orch` polls the relay's `/agents` and drives **each child the moment it appears** — never waiting
for all of them. A child that cannot start (quota, queue, failure) simply never shows up; the others are
unaffected. The set of targets is decided at runtime, which `matrix:` cannot express.

## Known trade-off

A child self-exits on a timer (`max-runtime`, default 300s) because the agent reconnects by design and
cannot be told "you are done" by closing a socket. So a finished child lingers at most that long. A
production build would add an explicit exit-after-idle to the agent.

Quick tunnels are temporary and rate-limited; for long-lived use, switch to a named tunnel on your own
domain.
