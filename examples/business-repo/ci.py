#!/usr/bin/env python3
"""A business-repo CI script. Runs on EVERY target runner (started by the runners repo), in that
runner's OS/toolchain. Nothing here knows about relays, secrets, tunnels or fan-out - the runners repo
owns all of that. Exit code is the job result."""
import os, platform, sys

print("hello from a business-repo script")
print("python  :", sys.version.split()[0])
print("platform:", platform.platform())
print("repo    :", os.environ.get("GITHUB_REPOSITORY", "?"))
# ... do the real work here ...
print("script OK")
sys.exit(0)
