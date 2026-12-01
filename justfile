set dotenv-load := false

default:
    @just --list

# Prepare development dependencies
setup:
    rustup component add clippy rustfmt llvm-tools-preview
    command -v cargo-llvm-cov >/dev/null || cargo install --locked cargo-llvm-cov
    cargo fetch --locked

# Build the optimized CLI
build:
    cargo build --release --locked --bin relay-jobs
    mkdir -p bin
    cp "${CARGO_TARGET_DIR:-target}/release/relay-jobs" bin/relay-jobs

# Run in human mode
run *args:
    cargo run --locked --bin relay-jobs -- {{ args }}

# Run in agent mode
run-ai *args:
    AGENT=1 cargo run --locked --bin relay-jobs -- {{ args }}

# Run behavioral tests
test:
    cargo test --locked

# Check formatting without rewriting
fmt-check:
    cargo fmt --check

# Strict static analysis
lint:
    cargo clippy --all-targets --locked -- -D warnings

# Format source
fmt:
    cargo fmt

# Run behavioral tests and enforce line and function coverage
coverage:
    cargo llvm-cov --locked --fail-under-lines 90 --fail-under-functions 90

# Validate formatting, static analysis, tests and coverage
check: fmt-check lint coverage
