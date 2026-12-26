#!/usr/bin/env bash
# The first commit of the stack with nothing after it: the whole workspace
# under clippy, the tests of the two crates it changes, the changed fuzz
# target, and the checks that read what it documents.
set -euo pipefail
git checkout -q HEAD~5
git log -1 --format='alone: %h %s'
[[ "$(git log -1 --format=%s)" == multipart:* ]]
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --locked --no-fail-fast -p vtop-upload -p vtop-cli
cp Cargo.lock fuzz/Cargo.lock
cargo check --manifest-path fuzz/Cargo.toml --bin session_files
