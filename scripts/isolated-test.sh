#!/usr/bin/env bash
set -euo pipefail
IMAGE="agent-bridge-mcp-test"
docker build -f Dockerfile.test -t "$IMAGE" .
docker run --rm --network=none --read-only --tmpfs /tmp:rw,mode=1777 "$IMAGE"
