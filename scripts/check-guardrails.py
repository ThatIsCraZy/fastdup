#!/usr/bin/env python3
"""Deterministic architecture and anti-slop guardrails for fastdup.

Enforces repository boundaries mechanically instead of relying on prose rules:
1. Crate dependency layering (DAG boundaries & control-plane isolation)
2. Workspace lint inheritance and audited unsafe_code containment
3. Ban on lint-disable escapes and unfinished stubs in Rust and TypeScript
4. Workspace-local artifact configuration and absence of prose ADR sprawl
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

ALLOWED_WORKSPACE_DEPS: dict[str, set[str]] = {
    "fastdup-copy-metrics": set(),
    "fastdup-format": {"fastdup-copy-metrics"},
    "fastdup-store": {"fastdup-format"},
    "fastdup-posix": {"fastdup-copy-metrics", "fuse3"},
    "fastdup-io-uring": {"fastdup-format", "fastdup-store"},
    "fastdup-testkit": {"fastdup-format", "fastdup-store"},
    "fastdup-similarity-bench": {"fastdup-format"},
    "fastdup-exact-bench": {"fastdup-format", "fastdup-io-uring", "fastdup-store"},
}

FORBIDDEN_DEPS: dict[str, set[str]] = {
    "fastdup-format": {"tokio", "axum", "axum-server", "rusqlite", "fuse3", "io-uring"},
    "fastdup-store": {"tokio", "axum", "axum-server", "rusqlite", "fuse3"},
    "fastdup-posix": {"axum", "axum-server", "rusqlite"},
    "fastdup-appliance": {"fastdup-control", "axum", "axum-server", "rusqlite"},
}

UNSAFE_SEAM_CRATES = {"fastdup-io-uring", "fastdup-similarity-bench"}

ALLOWED_UNSAFE_CODE_SRC_FILES = {
    "crates/fastdup-store/src/allocator_memory.rs",
    "crates/fastdup-store/src/long_lived_arena.rs",
    "crates/fastdup-store/src/maintenance_ioprio.rs",
    "crates/fastdup-store/src/prefix_context.rs",
    "crates/fastdup-store/src/seqcdc.rs",
    "crates/fastdup-store/src/similarity_simd.rs",
    "crates/fastdup-similarity-bench/src/immutable_mmap.rs",
}

RUST_FORBIDDEN_PATTERNS = [
    (re.compile(r"#!?\[allow\([^)]*\bwarnings\b"), "ban #[allow(warnings)]"),
    (re.compile(r"#!?\[allow\([^)]*\bclippy::all\b"), "ban #[allow(clippy::all)]"),
    (re.compile(r"#!?\[allow\([^)]*\bclippy::pedantic\b"), "ban #[allow(clippy::pedantic)]"),
    (re.compile(r"\btodo!\s*\("), "ban todo!() in src/"),
    (re.compile(r"\bunimplemented!\s*\("), "ban unimplemented!() in src/"),
    (re.compile(r"\bdbg!\s*\("), "ban dbg!() in src/"),
]

TS_FORBIDDEN_PATTERNS = [
    (re.compile(r"@ts-ignore\b"), "ban @ts-ignore"),
    (re.compile(r"@ts-expect-error\b"), "ban @ts-expect-error"),
    (re.compile(r"@ts-nocheck\b"), "ban @ts-nocheck"),
    (re.compile(r"eslint-disable"), "ban eslint-disable"),
    (re.compile(r":\s*any\b"), "ban explicit `: any`"),
    (re.compile(r"\bas\s+any\b"), "ban `as any` cast"),
]


def check_crate_boundaries(errors: list[str]) -> None:
    env = os.environ.copy()
    cargo_bin = Path.home() / ".cargo" / "bin"
    if cargo_bin.is_dir():
        env["PATH"] = f"{cargo_bin}:{env.get('PATH', '')}"

    result = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        errors.append(f"cargo metadata failed: {result.stderr.strip()}")
        return

    meta = json.loads(result.stdout)
    workspace_names = {pkg["name"] for pkg in meta["packages"]}

    for pkg in meta["packages"]:
        name = pkg["name"]
        normal_deps = {
            dep["name"]
            for dep in pkg["dependencies"]
            if dep["kind"] is None
        }
        ws_deps = normal_deps & workspace_names

        if name in ALLOWED_WORKSPACE_DEPS:
            extra = sorted(ws_deps - ALLOWED_WORKSPACE_DEPS[name])
            if extra:
                errors.append(
                    f"[layering] crate `{name}` has forbidden workspace dependencies: {', '.join(extra)}"
                )

        if name in FORBIDDEN_DEPS:
            bad = sorted(normal_deps & FORBIDDEN_DEPS[name])
            if bad:
                errors.append(
                    f"[layering] crate `{name}` must not depend on: {', '.join(bad)}"
                )


def check_lint_inheritance(errors: list[str]) -> None:
    root_toml = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    for required in (
        'unsafe_code = "deny"',
        'all = "deny"',
        'pedantic = "deny"',
    ):
        if required not in root_toml:
            errors.append(f"[lints] root Cargo.toml missing `{required}`")

    for manifest in sorted((ROOT / "crates").glob("*/Cargo.toml")):
        crate_name = manifest.parent.name
        text = manifest.read_text(encoding="utf-8")
        if crate_name in UNSAFE_SEAM_CRATES:
            for required in (
                'unsafe_op_in_unsafe_fn = "deny"',
                'all = "deny"',
                'pedantic = "deny"',
            ):
                if required not in text:
                    errors.append(
                        f"[lints] unsafe seam `{crate_name}` missing `{required}` in {manifest.relative_to(ROOT)}"
                    )
        else:
            if not re.search(r"\[lints\]\s+workspace\s*=\s*true", text):
                errors.append(
                    f"[lints] `{crate_name}` must inherit `[lints] workspace = true` in {manifest.relative_to(ROOT)}"
                )


def check_rust_sources(errors: list[str]) -> None:
    unsafe_allow_re = re.compile(r"#!?\[allow\([^)]*\bunsafe_code\b")
    for rs_file in sorted((ROOT / "crates").glob("*/src/**/*.rs")):
        rel = rs_file.relative_to(ROOT).as_posix()
        text = rs_file.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), start=1):
            if unsafe_allow_re.search(line) and rel not in ALLOWED_UNSAFE_CODE_SRC_FILES:
                errors.append(
                    f"[unsafe] unauthorized allow(unsafe_code) in {rel}:{lineno}"
                )
            for pattern, reason in RUST_FORBIDDEN_PATTERNS:
                if pattern.search(line):
                    errors.append(f"[rust-guardrail] {reason} at {rel}:{lineno}")


def check_web_sources(errors: list[str]) -> None:
    ui_src = ROOT / "web" / "fastdup-ui" / "src"
    for ts_file in sorted(ui_src.rglob("*")):
        if ts_file.suffix not in {".ts", ".tsx"}:
            continue
        rel = ts_file.relative_to(ROOT).as_posix()
        text = ts_file.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), start=1):
            for pattern, reason in TS_FORBIDDEN_PATTERNS:
                if pattern.search(line):
                    errors.append(f"[ts-guardrail] {reason} at {rel}:{lineno}")


def check_workspace_hygiene(errors: list[str]) -> None:
    if (ROOT / "docs" / "adr").exists():
        errors.append("[hygiene] docs/adr/ must not exist; encode invariants in code/tests/guardrails")

    agents_md = ROOT / "AGENTS.md"
    if agents_md.exists():
        non_empty_lines = [l for l in agents_md.read_text(encoding="utf-8").splitlines() if l.strip()]
        if non_empty_lines:
            errors.append(
                f"[hygiene] AGENTS.md contains {len(non_empty_lines)} prose lines; prefer deterministic guardrails over prose instructions"
            )

    for doc_rel in ("README.md", "README.de.md", "docs/index.html"):
        doc = ROOT / doc_rel
        if doc.exists() and "docs/adr" in doc.read_text(encoding="utf-8"):
            errors.append(f"[hygiene] stale docs/adr reference in {doc_rel}")

    cargo_cfg = ROOT / ".cargo" / "config.toml"
    if not cargo_cfg.exists():
        errors.append("[hygiene] missing .cargo/config.toml enforcing workspace-local artifacts")
    else:
        cfg_text = cargo_cfg.read_text(encoding="utf-8")
        if ".artifacts/target" not in cfg_text or ".artifacts/tmp" not in cfg_text:
            errors.append("[hygiene] .cargo/config.toml must pin target-dir and TMPDIR under .artifacts/")

    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    if "/.artifacts/" not in gitignore:
        errors.append("[hygiene] .gitignore must ignore /.artifacts/")


def main() -> int:
    errors: list[str] = []
    check_crate_boundaries(errors)
    check_lint_inheritance(errors)
    check_rust_sources(errors)
    check_web_sources(errors)
    check_workspace_hygiene(errors)

    if errors:
        print(f"Guardrail check FAILED ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print("Guardrail check PASSED: crate layering, unsafe containment, lint/TS bans, and workspace hygiene verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
