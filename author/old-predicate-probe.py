#!/usr/bin/env python3
"""Demonstrate which unsafe workflow edits the published Rust assertions admit."""

from pathlib import Path

workflow = Path(".github/workflows/build.yml").read_text()
build_line = "      - run: cargo build --release\n"
assert workflow.count(build_line) == 1


def published_assertions_pass(text: str) -> bool:
    return all(
        (
            "native-build:" in text,
            "name: Native release build (${{ matrix.os }})" in text,
            "os: [ubuntu-latest, macos-latest]" in text,
            "universal-apple-darwin" not in text,
            "cargo build --release" in text,
        )
    )


targeted = workflow.replace(
    build_line, "      - run: cargo build --release --target aarch64-apple-darwin\n", 1
)
moved = workflow.replace(build_line, "", 1).replace(
    "      - run: cargo nextest run --workspace --no-fail-fast\n",
    "      - run: cargo nextest run --workspace --no-fail-fast\n" + build_line,
    1,
)
assert targeted != workflow and moved != workflow
for name, candidate in (("baseline", workflow), ("target-flag", targeted), ("moved-step", moved)):
    print(f"{name}: published_assertions_pass={published_assertions_pass(candidate)}")
assert published_assertions_pass(workflow)
assert published_assertions_pass(targeted)
assert published_assertions_pass(moved)
