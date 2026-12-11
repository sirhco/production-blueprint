#!/usr/bin/env bash
set -euo pipefail

# Promotes a chosen stack from stacks/<lang>/ to the repository root and removes unused stacks cleanly.
# Usage:
#   ./scripts/init-stack.sh <go|rust|dotnet|python|typescript>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <go|rust|dotnet|python|typescript>" >&2
  exit 1
fi

TARGET_STACK="$1"
case "${TARGET_STACK}" in
  go) MANIFEST_KEY="go.mod" ;;
  rust) MANIFEST_KEY="Cargo.toml" ;;
  dotnet) MANIFEST_KEY="WebhookIngestor.sln" ;;
  python) MANIFEST_KEY="pyproject.toml" ;;
  typescript) MANIFEST_KEY="package.json" ;;
  *)
    echo "Error: Unsupported stack '${TARGET_STACK}'. Supported stacks: go, rust, dotnet, python, typescript." >&2
    exit 1
    ;;
esac

STACK_SRC="${REPO_ROOT}/stacks/${TARGET_STACK}"
if [[ ! -d "${STACK_SRC}" ]]; then
  echo "Error: Stack directory '${STACK_SRC}' does not exist (has init-stack already been run?)." >&2
  exit 1
fi

if [[ -f "${REPO_ROOT}/Taskfile.stack.yml" ]]; then
  echo "Error: Repository root already contains Taskfile.stack.yml." >&2
  exit 1
fi

echo "Promoting stack '${TARGET_STACK}' from stacks/${TARGET_STACK}/ to repository root..."

# Copy all stack files (including dotfiles if any) without overwriting shared root directories
cp -R "${STACK_SRC}/." "${REPO_ROOT}/"

# Remove unused stacks directory cleanly
rm -rf "${REPO_ROOT}/stacks"

# Update ops/docker-compose.yml build context to point at repo root Dockerfile
if [[ -f "${REPO_ROOT}/ops/docker-compose.yml" ]]; then
  python3 - "${REPO_ROOT}/ops/docker-compose.yml" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
text = p.read_text()
text = text.replace("context: ../stacks/go", "context: ..")
p.write_text(text)
PY
fi

# Update azure-pipelines.yml default STACK variable and Cache@2 manifest key paths
if [[ -f "${REPO_ROOT}/azure-pipelines.yml" ]]; then
  python3 - "${REPO_ROOT}/azure-pipelines.yml" "${TARGET_STACK}" "${MANIFEST_KEY}" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
stack_name = sys.argv[2]
manifest_key = sys.argv[3]
text = p.read_text()
text = text.replace("STACK: go", f"STACK: {stack_name}", 1)
text = text.replace("stacks/go/go.mod | stacks/rust/Cargo.toml", manifest_key)
p.write_text(text)
PY
fi

echo "Stack '${TARGET_STACK}' promoted cleanly to repository root. Run 'task verify-handoff && task ci' to verify."
