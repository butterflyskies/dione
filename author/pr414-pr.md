# docs(design): preserve the adopted architecture target

## Why

The design document mixed an adopted three-machine target with obsolete implementation notes. This change gives the target a clear home while keeping the current implementation map at the root.

## What changed

- Record the inbound custody, resident turn, outbound effect, and supervisor target separately from current behavior.
- Refresh the R1–R6 messaging boundary roadmap against current callers and Rust 1.98.
- Correct the `CLAUDE.md` description and link the design from the root map.

## Scope

This is documentation only. It does not change runtime behavior or import PR414's old release metadata, root redirect, package-test deletion, or optional workflow policy. The original PR414 remains open and unchanged.

## Blast radius

Only five documentation files change. The root implementation map keeps its existing content and adds one link to the target.

## Verification

- Exact-base source, local link and anchor, MSRV, diff allowlist, and whitespace checks passed.
- Independent exact-SHA source review passed, including 106 relative links. No Rust build was needed for this prose-only candidate.
