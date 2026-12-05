"""Async OCI Distribution client (httpx) - push/pull arbitrary files to ghcr (or any registry) as OCI
artifacts, WITHOUT the oras CLI. Built-in retries, chunk/stream upload, sha256 verification.

This is the "large file" path: a payload too big for the relay is pushed here from the runner (or the
orchestrator) and pulled on the other side. `oras` is not required and its no-retry pull is replaced
by explicit retry + digest checks.

Usage (inside a runner shell or the orchestrator)::

    async with OCIRegistry("ghcr.io", "x-access-token", token) as reg:
        ref = Ref.parse("ghcr.io/owner/repo:tag")
        await reg.push_file(ref, "/work/blob.bin")
        await reg.pull_to(ref, "/work/in", expected_name="blob.bin")

Only the OCI Distribution API is spoken: Bearer token from the registry's token endpoint, blob uploads
(POST session -> PATCH/PUT chunks), a manifest PUT, and blob GETs on pull.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from dataclasses import dataclass

import httpx


class OCIError(RuntimeError):
    pass


@dataclass
class Ref:
    registry: str   # host[:port], e.g. ghcr.io
    repo: str       # owner/name
    tag: str        # tag or digest

    @classmethod
    def parse(cls, s: str) -> "Ref":
        # host/repo[:tag|@digest]
        if "@" in s:
            left, dig = s.split("@", 1)
            tag = dig
        else:
            left, _, tag = s.rpartition(":")
            if "/" in tag or tag == "":
                # colon was part of a host:port, no tag
                left, tag = s, "latest"
        host, _, repo = left.partition("/")
        if not repo:
            raise OCIError(f"bad ref {s!r}: need host/repo[:tag]")
        return cls(host, repo, tag or "latest")

    @property
    def manifest_url_path(self) -> str:
        return f"/v2/{self.repo}/manifests/{self.tag}"


class OCIRegistry:
    """One registry client. `username` + `password` are the registry credentials (for ghcr pass the
    GitHub login and a token). A bearer token is fetched lazily per scope and cached."""

    def __init__(self, host: str, username: str, password: str, *, retries: int = 4,
                 chunk: int = 8 << 20, timeout: float = 120.0):
        self.host = host
        self.username = username
        self.password = password
        self.retries = retries
        self.chunk = chunk
        self._tokens: dict[str, str] = {}
        self._client = httpx.AsyncClient(timeout=timeout, follow_redirects=True)

    async def __aenter__(self): return self
    async def __aexit__(self, *exc): await self._client.aclose()

    # ---- auth ----
    async def _token(self, repo: str, actions: str) -> str:
        scope = f"repository:{repo}:{actions}"
        if scope in self._tokens:
            return self._tokens[scope]
        # 1) anonymous/bearer challenge
        r = await self._client.get(f"https://{self.host}/v2/", headers={"Authorization": ""})
        if r.status_code == 200:
            tok = ""  # registry allows anonymous
            self._tokens[scope] = tok
            return tok
        www = r.headers.get("www-authenticate", "")
        # parse: Bearer realm="https://...",service="..."
        realm = service = ""
        for part in www[len("Bearer "):].split(",") if www.startswith("Bearer ") else []:
            k, _, v = part.strip().partition("=")
            v = v.strip('"')
            if k == "realm": realm = v
            if k == "service": service = v
        if not realm:
            raise OCIError(f"no auth challenge from {self.host}: {www!r}")
        params = {"scope": scope}
        if service:
            params["service"] = service
        r = await self._client.get(realm, params=params,
                                   auth=(self.username, self.password) if self.username else None)
        if r.status_code != 200:
            raise OCIError(f"token fetch failed {r.status_code}: {r.text[:200]}")
        tok = r.json().get("token") or r.json().get("access_token", "")
        self._tokens[scope] = tok
        return tok

    async def _req(self, method: str, url: str, repo: str, actions: str, **kw) -> httpx.Response:
        """One authenticated request with retries on 5xx/429/network errors."""
        tok = await self._token(repo, actions)
        headers = dict(kw.pop("headers", {}))
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        last = None
        for attempt in range(1, self.retries + 1):
            try:
                r = await self._client.request(method, url, headers=headers, **kw)
                if r.status_code < 500 and r.status_code != 429:
                    return r
                last = OCIError(f"{method} {url} -> {r.status_code}: {r.text[:200]}")
            except (httpx.TransportError, httpx.ReadTimeout) as e:
                last = e
            await asyncio.sleep(min(2 ** attempt, 15))
        raise OCIError(f"request failed after {self.retries} tries: {last}")

    # ---- push ----
    async def push_file(self, ref: Ref, path: str, *, media_type: str = "application/octet-stream") -> str:
        """Push one file as the single layer of an OCI artifact. Returns the manifest digest."""
        size = os.path.getsize(path)
        digest = _sha256_file(path)
        blob_url = await self._upload_blob(ref, path, digest)
        # config: a tiny JSON blob (empty config is conventional)
        cfg = json.dumps({"architecture": "unknown", "os": "unknown"}).encode()
        cfg_digest = _sha256_bytes(cfg)
        await self._upload_blob_bytes(ref, cfg, cfg_digest)
        manifest = {
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                       "digest": cfg_digest, "size": len(cfg)},
            "layers": [{"mediaType": media_type, "digest": digest, "size": size,
                        "annotations": {"org.opencontainers.image.title": os.path.basename(path)}}],
        }
        mbody = json.dumps(manifest).encode()
        r = await self._req("PUT", f"https://{self.host}/v2/{ref.repo}/manifests/{ref.tag}",
                            ref.repo, "pull,push",
                            content=mbody,
                            headers={"Content-Type": "application/vnd.oci.image.manifest.v1+json"})
        if r.status_code not in (200, 201):
            raise OCIError(f"manifest PUT {r.status_code}: {r.text[:300]}")
        return r.headers.get("docker-content-digest", _sha256_bytes(mbody))

    async def _upload_blob(self, ref: Ref, path: str, digest: str) -> str:
        # POST to open a session, then PATCH chunks, then PUT with digest.
        r = await self._req("POST", f"https://{self.host}/v2/{ref.repo}/blobs/uploads/",
                            ref.repo, "pull,push")
        if r.status_code not in (201, 202):
            raise OCIError(f"upload start {r.status_code}: {r.text[:200]}")
        loc = r.headers.get("location")
        if not loc:
            raise OCIError("no upload location")
        if loc.startswith("/"):
            loc = f"https://{self.host}{loc}"
        with open(path, "rb") as f:
            while True:
                chunk = f.read(self.chunk)
                if not chunk:
                    break
                rr = await self._req("PATCH", loc, ref.repo, "pull,push", content=chunk,
                                     headers={"Content-Type": "application/octet-stream"})
                if rr.status_code not in (202, 204):
                    raise OCIError(f"chunk {rr.status_code}: {rr.text[:200]}")
                loc = rr.headers.get("location", loc)
                if loc.startswith("/"):
                    loc = f"https://{self.host}{loc}"
        sep = "&" if "?" in loc else "?"
        rr = await self._req("PUT", f"{loc}{sep}digest={digest}", ref.repo, "pull,push",
                             content=b"", headers={"Content-Type": "application/octet-stream"})
        if rr.status_code not in (201, 204):
            raise OCIError(f"blob commit {rr.status_code}: {rr.text[:200]}")
        return digest

    async def _upload_blob_bytes(self, ref: Ref, data: bytes, digest: str) -> str:
        # small blob: single POST + PUT (monolithic)
        r = await self._req("POST", f"https://{self.host}/v2/{ref.repo}/blobs/uploads/?digest={digest}",
                            ref.repo, "pull,push", content=data,
                            headers={"Content-Type": "application/octet-stream"})
        if r.status_code in (201, 204):
            return digest
        raise OCIError(f"config blob {r.status_code}: {r.text[:200]}")

    # ---- pull ----
    async def pull_to(self, ref: Ref, dest_dir: str, *, expected_name: str | None = None,
                      expected_sha256: str | None = None) -> str:
        """Pull the artifact's layer into dest_dir. Returns the file path."""
        r = await self._req("GET", f"https://{self.host}/v2/{ref.repo}/manifests/{ref.tag}",
                            ref.repo, "pull",
                            headers={"Accept": "application/vnd.oci.image.manifest.v1+json"})
        if r.status_code != 200:
            raise OCIError(f"manifest GET {r.status_code}: {r.text[:200]}")
        man = r.json()
        layers = man.get("layers") or []
        if not layers:
            raise OCIError("no layers in manifest")
        layer = layers[0]
        digest, size = layer["digest"], layer.get("size", 0)
        name = expected_name or (layer.get("annotations", {}) or {}).get(
            "org.opencontainers.image.title") or "blob"
        os.makedirs(dest_dir, exist_ok=True)
        out = os.path.join(dest_dir, name)
        # stream GET to a file with retry: on failure restart the file
        for attempt in range(1, self.retries + 1):
            try:
                await self._download_blob(ref, digest, out, size)
                got = _sha256_file(out)
                if expected_sha256 and not expected_sha256.startswith("sha256:"):
                    expected_sha256 = "sha256:" + expected_sha256
                if got == digest or (expected_sha256 and got == expected_sha256):
                    return out
                raise OCIError(f"digest mismatch {got} != {digest}")
            except Exception:
                if attempt == self.retries:
                    raise
                await asyncio.sleep(min(2 ** attempt, 15))
        return out

    async def _download_blob(self, ref: Ref, digest: str, out: str, size: int):
        tok = await self._token(ref.repo, "pull")
        headers = {"Authorization": f"Bearer {tok}"} if tok else {}
        async with self._client.stream("GET",
                f"https://{self.host}/v2/{ref.repo}/blobs/{digest}", headers=headers) as r:
            if r.status_code != 200:
                raise OCIError(f"blob GET {r.status_code}")
            with open(out, "wb") as f:
                async for chunk in r.aiter_bytes(1 << 20):
                    f.write(chunk)


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return "sha256:" + h.hexdigest()


def _sha256_bytes(b: bytes) -> str:
    return "sha256:" + hashlib.sha256(b).hexdigest()


# ---- CLI: so a runner can push/pull with `python -m gharunner.oci ...` (no oras) ----
async def _main(argv: list[str]) -> int:
    import argparse
    ap = argparse.ArgumentParser(prog="gharunner.oci")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("push", "pull"):
        p = sub.add_parser(name)
        p.add_argument("ref")
        p.add_argument("path")           # push: file; pull: dest dir
        p.add_argument("--user", default="x-access-token")
        p.add_argument("--password", default=os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN", ""))
        p.add_argument("--expect-sha256", default="")
    a = ap.parse_args(argv)
    ref = Ref.parse(a.ref)
    async with OCIRegistry(ref.registry, a.user, a.password) as reg:
        if a.cmd == "push":
            d = await reg.push_file(ref, a.path)
            print(f"uploaded: {a.ref}")
            print(f"digest: {d}")
        else:
            out = await reg.pull_to(ref, a.path, expected_sha256=a.expect_sha256 or None)
            print(f"pulled: {out}")
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(asyncio.run(_main(sys.argv[1:])))
