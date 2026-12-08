"""easysetup for ci.py — install pinned toolchains from prebuilt nix closures, from Python.

This is the same mechanism as the `easydev-org/easy-setup` GitHub Action, but
callable from a Python orchestration so a `ci.py` Task can get node / python /
go / cargo / maven / helm / … WITHOUT any per-gate YAML step and without
`$GITHUB_PATH`.

It fetches the static `easysetup` binary, runs `prepare` (makes /nix usable),
`install <tools>` (downloads + unpacks the closures), then sources the generated
env.sh so `node`/`pip`/`cargo` are on PATH for the rest of the job.

Two ways to use it:

  1. IN a ci.py Job, prepend `easysetup.shell_prefix("node pip")` to the shell.
     The Job's process installs the tools and then runs the real command:

        Job(name="test", kind="shell",
            shell=easysetup.shell_prefix("node pip") + "npm test && pytest")

  2. Directly, on the current machine (a runner or a dev box):

        easysetup.setup("go cargo")      # after this, go/cargo are on PATH

Reproducibility: the tool VERSIONS come from easy-setup's pinned nixpkgs
(nixos-26.11). The BINARY comes from easysetup-cli's release; pin it with
`cli_version=` (empty = newest).
"""
from __future__ import annotations

import os
import platform
import shutil
import subprocess
import tempfile

# The org that publishes the static installer binary.
CLI_REPO = "easydev-org/easysetup-cli"


def _arch() -> str:
    m = platform.machine().lower()
    if m in ("x86_64", "amd64"):
        return "amd64"
    if m in ("aarch64", "arm64"):
        return "arm64"
    raise SystemExit("easysetup: unsupported architecture %s" % m)


def _fetch_binary(cli_version: str = "", token: str = "") -> str:
    """Download + verify the static easysetup binary, return its path."""
    env = dict(os.environ)
    tok = token or env.get("GITHUB_TOKEN", "") or env.get("GH_TOKEN", "")
    arch = _arch()
    if cli_version:
        tag = cli_version
    else:
        # /releases/latest answers 302 whose Location ends in the tag. Block the
        # redirect so we can READ the header (urllib otherwise follows it and the
        # final response has no Location).
        import urllib.error
        import urllib.request

        class _NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *a, **k):  # noqa: D401
                return None

        opener = urllib.request.build_opener(_NoRedirect)
        req = urllib.request.Request("https://github.com/%s/releases/latest" % CLI_REPO,
                                     method="HEAD")
        if tok:
            req.add_header("Authorization", "Bearer " + tok)
        loc = ""
        try:
            with opener.open(req, timeout=60) as r:
                loc = r.headers.get("Location", "")
        except urllib.error.HTTPError as e:
            loc = e.headers.get("Location", "") or ""
        tag = loc.rsplit("/tag/", 1)[-1].strip()
        if not tag:
            raise SystemExit("easysetup: could not resolve latest cli tag")
    base = "https://github.com/%s/releases/download/%s" % (CLI_REPO, tag)
    asset = "easysetup-linux-%s" % arch
    dest = os.path.join(tempfile.mkdtemp(prefix="easysetup-"), "easysetup")
    headers = {"Authorization": "Bearer " + tok} if tok else {}

    import urllib.request
    def _get(url, out):
        req = urllib.request.Request(url)
        for k, v in headers.items():
            req.add_header(k, v)
        with urllib.request.urlopen(req, timeout=120) as r, open(out, "wb") as f:
            shutil.copyfileobj(r, f)

    _get(base + "/" + asset, dest)
    _get(base + "/" + asset + ".sha256", dest + ".sha256")
    want = "".join(open(dest + ".sha256").read().split())[:64]
    if len(want) != 64:
        raise SystemExit("easysetup: published checksum is not a 64-char digest")
    os.chmod(dest, 0o755)
    # The binary verifies itself (no sha256sum needed on a minimal image).
    subprocess.run([dest, "checksum", "--expect", want, dest], check=True)
    return dest


def setup(tools, *, cli_version: str = "", env_script: str = "", token: str = "") -> str:
    """Install `tools` (space-joined str or list) and make them usable. Returns env.sh path."""
    if isinstance(tools, (list, tuple)):
        tools = " ".join(tools)
    tools = (tools or "").strip()
    if not tools:
        raise SystemExit("easysetup.setup: no tools requested")
    binp = _fetch_binary(cli_version, token)
    # /nix must exist and be writable; `prepare` handles root-vs-user.
    subprocess.run([binp, "prepare"], check=True)
    subprocess.run([binp, "install", tools], check=True)
    out = env_script or os.path.join(os.path.dirname(binp), "env.sh")
    try:
        subprocess.run([binp, "env", out], check=True, stdout=subprocess.DEVNULL)
    except Exception:  # noqa: BLE001
        out = os.path.join(tempfile.mkdtemp(), "env.sh")
        subprocess.run([binp, "env", out], check=True, stdout=subprocess.DEVNULL)
    return out


def shell_prefix(tools, *, cli_version: str = "", token_env: str = "GITHUB_TOKEN") -> str:
    """A bash snippet that installs `tools` and puts them on PATH, to PREPEND to a Job.

    The snippet is self-contained (fetches+installs the tools at job start), so it
    works with the gharunner bare child that has no action/`$GITHUB_PATH`.
    """
    if isinstance(tools, (list, tuple)):
        tools = " ".join(tools)
    tools = (tools or "").strip()
    # Emit a shell that invokes THIS module's CLI entry (see __main__ below), then
    # sources the env.sh it writes. Keeping the logic in Python (not a big bash
    # blob here) means one implementation for the action, ci.py, and prod.
    return (
        'set -e\n'
        'ES_ENV="$(python3 -m gharunner.easysetup --tools %s --cli-version %s --token-env %s)"\n'
        '. "$ES_ENV"\n'
    ) % (_shq(tools), _shq(cli_version), _shq(token_env))


def _shq(s: str) -> str:
    return "'" + s.replace("'", "'\\''") + "'"


def _cli(argv) -> int:
    import argparse
    ap = argparse.ArgumentParser(prog="gharunner.easysetup",
                                 description="install easy-setup toolchains from Python")
    ap.add_argument("--tools", required=True, help="space-separated setup names")
    ap.add_argument("--cli-version", default="", help="easysetup-cli tag (empty = latest)")
    ap.add_argument("--env-script", default="")
    ap.add_argument("--token-env", default="GITHUB_TOKEN")
    a = ap.parse_args(argv)
    tok = os.environ.get(a.token_env, "") if a.token_env else ""
    out = setup(a.tools, cli_version=a.cli_version, env_script=a.env_script, token=tok)
    # Print ONLY the env.sh path, so `$(...)` in shell_prefix captures it.
    print(out)
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(_cli(sys.argv[1:]))
