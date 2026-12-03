#!/usr/bin/env bash
# Workspace status for --config=release: build metadata only. The published version comes from
# .bazelrc.release-version; a git-describe version here would break CP's nano-versions.
set -euo pipefail

echo "STABLE_GIT_COMMIT $(git rev-parse HEAD 2>/dev/null || echo unknown)"
echo "STABLE_GIT_BRANCH $(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
echo "STABLE_SEMAPHORE_JOB_ID ${SEMAPHORE_JOB_ID:-none}"
echo "STABLE_VERSION ${IMAGE_VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo 0.0.0-dev)}"
echo "TIMESTAMP $(date -u +%Y-%m-%dT%H:%M:%SZ)"
