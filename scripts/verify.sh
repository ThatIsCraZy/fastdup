#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR="$ROOT/.artifacts/target"
export TMPDIR="$ROOT/.artifacts/tmp"
mkdir -p "$TMPDIR"
cd "$ROOT"

case "$#:${1:-}" in
  0:) test_args=(--lib) ;;
  1:--full) test_args=() ;;
  *) echo "Usage: $0 [--full]" >&2; exit 2 ;;
esac

echo "==> Architecture guardrails"
python3 scripts/check-guardrails.py

echo "==> Rust formatting"
cargo fmt --all -- --check

# RustEmbed reads the checked-in dist tree. Build the UI in an isolated
# directory so Rust and UI verification can safely run at the same time.
(
  echo "==> Web UI typecheck, build & tests"
  cd web/fastdup-ui
  out=$(mktemp -d "$TMPDIR/verify-ui.XXXXXXXX")
  trap 'rm -rf -- "$out"' EXIT
  npm run build -- --outDir "$out" --emptyOutDir
  npm test
) &
ui_pid=$!

(
  echo "==> Rust static analysis"
  cargo clippy --locked --workspace --lib --bins -- -D warnings
  echo "==> Rust verification tests"
  cargo test --locked --workspace "${test_args[@]}"
) &
rust_pid=$!

status=0
wait "$rust_pid" || status=$?
wait "$ui_pid" || status=$?
if ((status != 0)); then
  exit "$status"
fi

echo "ALL CHECKS PASSED"
