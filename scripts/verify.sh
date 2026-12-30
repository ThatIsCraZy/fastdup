#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"
mkdir -p "$ROOT/.artifacts/target" "$ROOT/.artifacts/tmp"
export CARGO_TARGET_DIR="$ROOT/.artifacts/target"
export TMPDIR="$ROOT/.artifacts/tmp"

FULL=0
if [[ "${1:-}" == "--full" ]]; then
  FULL=1
fi

echo "==> [1/5] Architecture & anti-slop guardrails"
python3 "$ROOT/scripts/check-guardrails.py"

echo "==> [2/5] Rust formatting (rustfmt --check)"
(cd "$ROOT" && cargo fmt --all -- --check)

echo "==> [3/5] Rust static analysis (clippy -D warnings)"
(cd "$ROOT" && cargo clippy --workspace --lib --bins -- -D warnings)

echo "==> [4/5] Rust verification tests"
if [[ "$FULL" -eq 1 ]]; then
  (cd "$ROOT" && cargo test --workspace)
else
  (cd "$ROOT" && cargo test --workspace --lib)
fi

echo "==> [5/5] Web UI typecheck, build & tests"
(cd "$ROOT/web/fastdup-ui" && npm run build && npm test)

echo "ALL CHECKS PASSED"
