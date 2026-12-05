# gha-runner

The **runner factory** for the ghactrl model: one org-owned repo that owns ALL the logic for starting
runners, and a fixed action that every business repo calls.

```
business repo                        gha-runner (this repo)
─────────────                        ──────────────────────
ci.py  (your script)                 run-script.yml
ci.yml ─ uses: gha-runner/run@main ──dispatch──▶  orchestrate job:
           (script contents +            • checkout + build ghactrl's orchestrator
            targets + app token)         • start relay (in-process)
                                         • cloudflared QUICK TUNNEL (public wss://)
                                         • dispatch console-child.yml per OS
                                         • each child's agent dials the tunnel
                                         • drive EACH child the moment it appears
                                         • report + artifact
```

A business repo is just a **coordinator**: it runs on a tiny runner, calls one action, and waits. The
real work happens on child runners (any OS) started by this repo.

## A business repo needs exactly two files

```
your-repo/
├── ci.py                          # the script to run on every target
└── .github/workflows/ci.yml       # 3 lines: call the fixed action
```

See [`examples/business-repo/`](examples/business-repo) for both. The workflow:

```yaml
- uses: easydev-org/gha-runner/run@main
  with:
    script: ci.py
    targets: ubuntu-latest,macos-latest,windows-latest
    token: ${{ steps.app.outputs.token }}
```

## The token (automatic, no long-lived PAT)

`GITHUB_TOKEN` cannot dispatch to **another** repo, so a token that may write to `gha-runner` is needed.
The example uses a **GitHub App** installed once on the org: `actions/create-github-app-token` mints a
short-lived token each run, scoped to `gha-runner` only. (A fine-grained PAT works too, but an App token
is auto-rotated and preferred.)

One-time setup:
1. Create a GitHub App on the org with **Actions: write** on `gha-runner`; install it.
2. Store `RUNNERS_APP_ID` (a repo/org **variable**) and `RUNNERS_APP_PRIVATE_KEY` (a **secret**) in the
   business repo (or as org-level, shared).

## What lives where

| | business repo | gha-runner |
|---|---|---|
| workflow | `uses: gha-runner/run@main` | `run-script.yml`, `console-child.yml` |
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
