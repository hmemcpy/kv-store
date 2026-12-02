# KV store

The owner's full specification is `docs/design.md`. Treat its correctness requirements and comparative checks as acceptance requirements, not suggestions to skip. `docs/interfaces.md` defines the subprocess interface shared by implementation and validation threads. Request a contract change from the coordinating thread before changing it.

This is a new Rust project. Run `bash .agents/setup` when Rust is absent. Use Rust 1.91.1 and safe Rust in every target; each crate root must forbid unsafe code and inherit the workspace lints. Production and benchmark code must not use `unwrap()` or `expect()`. The owner permits `unwrap()` in tests; scope any Clippy allowance to test code. Tests may also return `Result`. `expect()` remains denied. The owner approved Tokio in tests, benchmarks, and the TCP connection layer. The initial blocking baseline remains a comparison reference; keep disk synchronization on the dedicated writer, outside async runtime workers. Other dependencies need an explicit reason and any approval required by the design.

Required gates are `cargo fmt --all -- --check`, `cargo check --workspace --all-targets --all-features`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, and `cargo test --workspace --all-features`. Run the real subprocess validations and comparisons too. A passing unit test suite alone is not completion.

The owner requires commits directly on `main`, fast-forward updates only, and no merge commits. Do not create or use feature branches. During this coordinated implementation, the coordinating thread is the sole publisher to `main`; contributing threads provide their scoped files for integration and validation there.

Keep changes scoped to your assigned files. Other threads have independent checkouts, so a local commit or message does not share code. The coordinator integrates and validates the combined changes. Report source revisions, commands, results, and remaining requirements. Never label a stub, an unrun scenario, or a deliberately weaker alternative as verified baseline behavior.
