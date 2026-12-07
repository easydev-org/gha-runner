#!/usr/bin/env python3
"""Self-test payload: no gharunner import, runs on any target. Just proves the reusable-workflow path
(checkout caller -> mint token -> dispatch -> child runners -> script executes) is green end-to-end."""
import platform
import os

print(f"selftest OK on {platform.system()}-{platform.machine()} host={os.environ.get('COMPUTERNAME') or os.uname().nodename}")