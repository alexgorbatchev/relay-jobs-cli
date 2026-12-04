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

# Remove ignored, reinstallable outputs and expired scratch files
clean:
    #!/bin/sh
    set -eu
    git config --no-includes --file .cleanup --list >/dev/null
    targets=$(git config --no-includes --file .cleanup --get-all clean.path) || test "$?" -eq 1
    printf '%s\n' "$targets" | while IFS= read -r target; do
        case "$target" in
            '') continue ;;
            /*|../*|*/../*|*/..|..|.|./*|*/./*) exit 1 ;;
            */) [ -d "$target" ] && [ ! -L "${target%/}" ] || continue ;;
            *) [ -f "$target" ] && [ ! -L "$target" ] || continue ;;
        esac
        git --literal-pathspecs clean -fdX -- "$target"
    done
    if [ -d .tmp ] && [ ! -L .tmp ] && git check-ignore -q -- .tmp/; then
        find .tmp -xdev -mindepth 1 -maxdepth 1 -type f -mtime +0 -ctime +0 \
            -exec git --literal-pathspecs clean -fX -- {} +
    fi
