# Build and test timings, 2026-12-30

## Local Rust workflow

Two clean copies of `8f10f2e` used the same lockfile, Rust 1.101.0, four Cargo
jobs and four logical CPUs on an x86-64 Linux VM. Both copies used the shorter
test socket path so the nested working directory fit the Unix socket limit.
The updated copy included the development and test profiles, fixture changes
and bounded SeqCDC reads. The dependency upgrades and other storage changes
were excluded from this comparison.

| Step | Baseline | Updated |
| --- | ---: | ---: |
| Build all test targets from an empty target directory | 84.58 s | 100.04 s |
| Run the compiled workspace suite | 148.66 s | 109.95 s |
| Rebuild after a small edit in `fastdup-store` | 40.27 s | 11.05 s |
| Target directory after the initial build | 5.94 GiB | 3.27 GiB |
| Passed / failed / ignored | 1,220 / 0 / 31 | 1,224 / 0 / 31 |

The updated run overlapped a local CI simulation on other cores. Repeating
the updated build without that simulation took 77.64 s from an empty target
directory and 7.63 s after the same edit. Cold build time varied substantially
with host load. Both runs showed faster incremental rebuilds.

The four new tests cover short and empty reads, premature EOF, range overflow
and extending writes in the in-memory fault model. The same integration test
targets remain independently runnable.

The commands below assume a populated Cargo registry and an empty target
directory. The edit changed a diagnostic string in the store library. The
final measurement repeated the first Cargo command after that edit.

```bash
mkdir -p .artifacts/tmp
export CARGO_BUILD_JOBS=4
taskset -c 6-9 cargo +1.101.0 test --workspace --locked --offline --no-run --timings
du -sk .artifacts/target
taskset -c 6-9 cargo +1.101.0 test --workspace --locked --offline --no-fail-fast
```

## Local CI simulation

With the updated dependencies and `CARGO_INCREMENTAL=0`, two local runs of
`./scripts/verify.sh` took 81.73 s with an empty target directory and 44.56 s
after restoring the dependency cache. Both passed the guardrails, formatting,
Clippy, 455 Rust library tests and 78 UI tests. The 22 ignored Rust library
tests remained ignored.

The second run retained the Cargo registry index, downloaded archives and
570 MiB of compiled dependencies. The workspace crates and vendored fuse3
were rebuilt. Both runs started with the UI packages installed. These
measurements exclude network transfer and cache archiving time.
