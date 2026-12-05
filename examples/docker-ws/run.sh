#!/bin/sh
# A workspace job. It runs on the runner with cwd = the workspace dir. Declares an artifact.
set -eu
echo "hello from a workspace on $(uname -s)"
docker compose ps || true
echo "RESULT: {\"workspace\":true}"
# produce a file the orchestrator collects back over the agent
echo "built at $(date -u)" > result.txt
echo "artifact: $(pwd)/result.txt"
