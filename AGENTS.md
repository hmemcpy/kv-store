# KV store

The owner's full specification is `docs/design.md`. Treat its correctness requirements and comparative checks as acceptance requirements, not suggestions to skip. `docs/interfaces.md` defines the subprocess interface shared by implementation and validation threads. Request a contract change from the coordinating thread before changing it.

This is a new Rust project. Run `bash .agents/setup` when Rust is absent. Use Rust 1.91.1 and safe Rust in every target; each crate root must forbid unsafe code and inherit the workspace lints. Do not use `unwrap()` or `expect()`, including in tests and experiments. Tests may return `Result`. The baseline uses the standard library. Experimental dependencies need an explicit reason and any approval required by the design.

Required gates are `cargo fmt --all -- --check`, `cargo check --workspace --all-targets --all-features`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, and `cargo test --workspace --all-features`. Run the real subprocess validations and comparisons too. A passing unit test suite alone is not completion.

Keep changes scoped to your assigned files. Other threads have independent checkouts, so a local commit or message does not share code. The coordinator integrates and validates the combined changes. Report source revisions, commands, results, and remaining requirements. Never label a stub, an unrun scenario, or a deliberately weaker alternative as verified baseline behavior.
