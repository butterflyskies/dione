# Dione Coding Standards

Informed by Rain's (sunshowers) conventions from
[cargo-nextest](https://github.com/nextest-rs/nextest) and
[Rust CLI Recommendations](https://rust-cli-recommendations.sunshowers.io/).

## Guidance precedence

This document is the authoritative coding standard. Linked project documents
cannot relax its mandatory requirements. When compatible project requirements
differ, apply the stricter requirement. If project documents contradict each
other, identify the requirements and sources in the PR review, explain the
resolution, and update this document and the conflicting text to agree.

---

## Workspace & Cargo.toml

Centralize all dependency versions in the root `Cargo.toml` under
`[workspace.dependencies]`. Individual crates reference them with
`.workspace = true`. This eliminates version drift across crates.

```toml
[workspace]
resolver = "2"
members = ["dione", "dione-core"]

[workspace.package]
edition = "2024"

[workspace.dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "macros", "signal"] }
serde = { version = "1.0", features = ["derive"] }
thiserror = "2.0"
tracing = "0.1"

[workspace.lints.clippy]
format_push_string = "warn"
ref_option = "warn"
```

Crate-level `Cargo.toml` references workspace settings:

```toml
[package]
edition.workspace = true

[dependencies]
tokio.workspace = true
serde.workspace = true

[lints]
workspace = true
```

Optimize heavy dev dependencies even in debug mode:

```toml
[profile.dev.package.backtrace]
opt-level = 3
```

Release profile uses stripped binaries with LTO:

```toml
[profile.release]
lto = true
strip = true
```

---

## Error handling

### Error struct + ErrorKind enum pattern

The struct carries context (file path, config key, user ID, etc.), the kind
enum carries the variant. This gives callers both structured access to what went
wrong and rich display output.

```rust
#[derive(Debug, Error)]
#[error("failed to load config from `{path}`")]
pub struct ConfigError {
    pub path: Utf8PathBuf,
    #[source]
    pub kind: ConfigErrorKind,
}

#[derive(Debug, Error)]
pub enum ConfigErrorKind {
    #[error(transparent)]
    Io(std::io::Error),
    #[error(transparent)]
    Deserialize(Box<serde_path_to_error::Error<toml::de::Error>>),
}
```

### Rules

- `thiserror` for all error types. Each module defines its own.
- `color_eyre` in `main()` for rich developer-facing error reports with
  backtraces.
- Never `unwrap()` or `expect()` in production code. Only acceptable in tests
  and in `main()` for startup-time config that genuinely cannot proceed without.
- Error propagation with `?` everywhere. Functions return `Result<T, E>`.
- Error display messages are **lowercase sentence fragments** suitable for
  chaining: `"failed to parse config"`, not `"Failed to parse config"` or
  `"Config parsing error"`.
- Graceful degradation: a failed API call or DB query logs and responds to the
  user with a friendly error. Never crash the bot.
- Error types follow [Type system patterns](#type-system-patterns), including
  exhaustive variants and typed errors until protocol or presentation translation.

---

## Async patterns

- All I/O through `tokio`. No blocking calls on the async runtime.
- `tokio::spawn` for truly independent background work (periodic metering
  flush, personality reflection, etc.).
- Prefer structured concurrency — `tokio::select!`, `JoinSet` — over
  fire-and-forget spawns.
- Channel-based communication (`tokio::sync::mpsc`, `broadcast`) between
  subsystems rather than shared mutable state.
- No `Arc<Mutex<T>>` unless absolutely necessary. Prefer message-passing.
- Be selective with async. Use it for I/O and concurrency; keep business logic
  synchronous where possible.
- For coordination: dedicated channels per task, not broadcast.

---

## Module boundaries & visibility

- **`mod.rs` files only for re-exports.** No nontrivial logic. Put logic in
  named submodules (`imp.rs`, `routing.rs`, etc.).
- Internal types are `pub(crate)` or `pub(super)`. Only what command handlers
  need is fully `pub`.
- No module reaches into another module's internals. Go through the public
  facade.
- Traits for cross-cutting abstractions only where there's a real second
  implementation (e.g., testing mocks). Not speculative.
- **Binary vs library separation**: `main.rs` is minimal, calls into lib.
  Actual logic lives in modules under the library crate.

---

## Naming conventions

| Kind | Convention | Example |
|------|-----------|---------|
| Types | `PascalCase` | `ContextBuilder`, `ModelRoute` |
| Functions/methods | `snake_case` | `assemble_context`, `route_model` |
| Constants | `SCREAMING_SNAKE_CASE` | `MAX_CONTEXT_TOKENS` |
| Modules | `snake_case` | `memory`, `permissions` |
| Enum variants | `PascalCase` | `ModelRoute::Haiku` |

- No abbreviations unless universally understood. `msg` and `ctx` are fine.
  `perm_mgr` is not.
- Domain types follow [Type system patterns](#type-system-patterns).

---

## Imports

- Always import at the top of the module. Never inside function bodies
  (exception: `#[cfg]`-gated imports).
- Import `std::fmt` as a module and use `fmt::Display`. Never write
  `std::fmt::Display` as a fully qualified path.
- Prefer importing types directly. Import modules when conventional
  (e.g., `use std::fmt`).
- `cargo xfmt` handles grouping (see [Formatting & linting](#formatting--linting)).

---

## Testing

### Runner

Use `cargo nextest run` as the test runner. Not `cargo test`.

### Organization

- `#[cfg(test)] mod tests` in the same file for unit tests.
- Integration tests in a separate `tests/` directory (or `integration-tests/`
  crate if complex).
- Fixture data in dedicated modules or files. Prefer models over hand-written
  spot checks.

### Practices

- Unit tests for pure logic: routing decisions, permission checks, context
  assembly.
- Integration tests for cross-module behavior.
- Mock external services (Anthropic API, Discord, Qdrant) via traits. Tests
  never hit real APIs.
- `#[tokio::test]` for async tests.
- Test **behavior**, not implementation details.
- Assert an observable result against a literal expectation. A test that accepts
  every return value, only checks that code did not panic, or only writes a
  visual artifact does not count as coverage.
- Pair rejection and absence cases with an allowed case at the same boundary;
  a function that rejects or drops everything must fail the test.
- For a high-risk regression, temporarily break the protected behavior and
  run its targeted test. Keep the test only if that run fails for the intended
  reason, then restore the implementation.

### Testing crates

| Crate | Purpose |
|-------|---------|
| `insta` | Snapshot testing. Context assembly output, serialized responses. |
| `test-case` | Parameterized tests. Routing logic, permission matrix. |
| `pretty_assertions` | Better diff output on assertion failures. |

Snapshot testing configuration (`.config/insta.yaml`):

```yaml
test:
  runner: nextest
```

---

## Logging & observability

- `tracing` with structured fields, not string interpolation.
- Every external API call (Anthropic, Qdrant, MCP, Discord) logged at `debug`
  with timing.
- Token usage logged at `info` on every Claude response.
- Span-based tracing: follow a request from Discord message through context
  assembly, API call, and response.

### Log levels

| Level | Use |
|-------|-----|
| `error` | Failures needing attention. Bot cannot fulfill request. |
| `warn` | Degraded behavior. Fallback used, retry needed. |
| `info` | Operational events. Bot started, command received, tokens spent. |
| `debug` | Troubleshooting. API call details, context assembly steps. |
| `trace` | Wire-level. Raw HTTP bodies, full prompt text. |

---

## Configuration

- TOML config file for static settings (URLs, budget limits, role mappings).
  Use the `.config/` directory convention where appropriate.
- Environment variables for secrets (tokens, API keys). Never in config files.
- `config.rs` parses configuration into validated domain types under
  [Type system patterns](#type-system-patterns). Raw deserialization structs stay
  inside the configuration adapter.
- Sensible defaults for everything that can have one.
- Validate at startup. Fail fast with clear error messages if config is wrong.

---

## Formatting & linting

### Formatting

Use `cargo xfmt` via a `.cargo/config.toml` alias:

```toml
[alias]
xfmt = "fmt -- --config imports_granularity=Crate --config group_imports=One --config format_code_in_doc_comments=true"
```

This gives:
- **`imports_granularity=Crate`**: groups imports by crate, merging individual
  items from the same crate.
- **`group_imports=One`**: all imports in a single group (no blank lines between
  std/external/crate imports).
- **`format_code_in_doc_comments=true`**: formats Rust code blocks inside doc
  comments.

### Linting

- `cargo clippy -- -W clippy::all` — fix all warnings before code is complete.
- Use `#[expect(...)]` instead of `#[allow(...)]` when suppressing lints. The
  `expect` attribute warns if the lint is no longer triggered, keeping the
  codebase clean of stale suppressions.
- Targeted clippy lints in `[workspace.lints.clippy]`. Not `clippy::pedantic`.
- `RUSTFLAGS: -D warnings` in CI to treat warnings as errors.

---

## Documentation

- `///` doc comments on all public types and functions.
- `#![warn(missing_docs)]` on library crates.
- `//!` module-level docs explaining purpose and key concepts.
- Comments explain **"why"**, not "what". Always end with periods. Sentence
  case in headings. Oxford comma.
- Don't omit articles ("a", "an", "the").
- No inline comments except where the *why* isn't obvious from the code.
- Do not add narrative comments in function bodies. Only comment when something
  is non-obvious or needs a deeper "why" explanation.
- README.md for project setup, architecture overview, and deployment.

---

## Serde discipline

- **Never** `#[serde(flatten)]`. It breaks `serde_ignored` due to internal
  buffering.
- **Never** `#[serde(untagged)]` for deserializers. It produces poor error
  messages. Write custom visitors instead.
- Use `serde_path_to_error` to get precise error paths in deserialization
  failures.
- Use `serde_ignored` to detect and warn about unrecognized config keys.
- Deserialization must preserve the construction invariants defined in
  [Type system patterns](#type-system-patterns), including persisted state.

---

## Paths

Use `camino::Utf8PathBuf` instead of `PathBuf` when paths are known to be
UTF-8. This covers config paths, data directories, and most application-level
path handling.

---

## Type system patterns

This section is the authoritative type policy. Apply it to internal code and
public APIs. A successful build does not establish compliance with these rules.

- Use distinct types for semantic domain values, including identities, reply
  handles, credentials, units, and constrained values. A `UserId` and a `GuildId`
  must not be interchangeable because both contain the same underlying type.
  Reuse existing domain or SDK types, including Serenity's Discord ID types.
  Otherwise define newtypes. Type aliases do not enforce this distinction.
- Keep unrestricted text as `str` or `String` and ordinary counts as numeric
  types. A wrapper must encode domain meaning or an invariant. Do not add one
  solely to describe a value more precisely.
- Keep a validated type's representation private. Constructors, conversions,
  builders, and mutation methods must preserve its invariants. Do not expose
  fields or mutable access that lets callers bypass validation. A public enum
  variant must carry types that preserve its invariants when constructed directly.
- Parse external data into domain types before domain logic uses it. This rule
  includes network input, tool arguments, configuration, environment variables,
  database rows, and persisted state. Where an external format requires raw
  wire or storage structs, keep them inside their adapters and convert into
  domain types at entry.
- Deserialization must enforce the same invariants as ordinary construction.
  Use a validating `TryFrom` through `#[serde(try_from = "...")]`, a custom
  deserializer, or validating field parsers. A plain derived `Deserialize` must
  not bypass constructor checks. Cover both valid and rejected input at the
  actual boundary.
- Trust established value invariants inside domain logic. Check facts that can
  change, such as authorization, expiry, revocation, and resource existence,
  when the operation requires them. A valid identifier does not prove current
  authority to act.
- Make invalid state combinations unrepresentable. Use enums with required
  payloads for mutually exclusive states. Derive redundant state rather than
  synchronize booleans and optional fields. Choose representations that make
  required operations total, such as a head and a tail for a nonempty sequence.
- Match domain enums exhaustively. Do not use wildcard arms that silently accept
  future variants. `#[non_exhaustive]` is banned, including on public error enums.
  Check affected consumers and version breaking changes deliberately under
  [Compatibility and review](#compatibility-and-review).
- Use checked conversions when narrowing, changing signedness, or converting
  values in ways that can lose domain meaning. Do not bypass type guarantees
  with unchecked casts, unsafe coercions, or assertions that substitute for
  validation. Convert explicitly between units and semantic domains.
- Give each domain concept one authoritative type and validation policy.
  Generate or reuse wire types from an authoritative schema when one exists.
  Convert explicitly when a protocol's representation differs from the domain
  model. Do not maintain parallel definitions of the same domain contract.
- Keep errors typed until a protocol or presentation boundary translates them.
  Preserve categories and causes that callers need to handle. Do not replace
  internal errors with strings for convenience. Hold secrets in
  `secrecy::SecretString` or an equivalent protected type until consumption.
- Use builders for complex construction and lifetimes where borrowing avoids
  unnecessary clones. Every completed builder value must satisfy its type's
  invariants. Do not add lifetime annotations where they are unnecessary.

New code must satisfy this policy. When a change alters a semantic contract,
migrate that contract and its callers together. Record unchanged preexisting
violations in the PR review with their paths and scope, and do not extend them.
A documentation update does not establish that existing code complies.
Use the [type review checklist](docs/pr-ready.md#review-type-contracts) for evidence.

---

## Dependencies

- Prefer well-maintained crates with active GitHub repos.
- Pin major versions in `Cargo.toml` (e.g., `tokio = "1"`, not `"*"`).
- Minimal feature flags. Only enable what we use.
- `cargo audit` periodically for security vulnerabilities.

---

## Commits

- **Atomic commits**: each commit is a logical unit of change.
- **Bisectable history**: every commit must build and pass all checks.
- **Separate concerns**: formatting fixes and refactoring in separate commits
  from feature changes.
- Commit and push after each successful change (per workflow preferences).

---

## Anti-patterns to avoid

1. `.clone()` instead of borrowing — unnecessary allocations.
2. `.unwrap()` / `.expect()` overuse — use `unwrap_or`, `unwrap_or_default`,
   or propagate errors.
3. `.collect()` too early — prefer lazy iteration. Only collect when multiple
   passes are needed.
4. `unsafe` without clear need.
5. Over-abstracting with traits/generics — keep code concrete and readable.
6. Global mutable state — breaks testability and thread safety.
7. Macros that hide logic — keep logic visible and debuggable.
8. Ignoring lifetime annotations — but don't add them where not needed.
9. Premature optimization — correctness first.

---

## Positive patterns

- Prefer a method in an `impl` block over a free function when the function
  works on a type that the crate owns. When several helpers take the same type
  and read its fields, move them onto that type. If no existing type owns the
  job, ask whether the function reveals a missing type. If not, leave it free.
  Do not move an unrelated helper onto the nearest type only to have fewer free
  functions.
- `const` slices for rule sets (zero-cost, no allocation).
- `.contains()` over `.iter().any()` for slice membership.
- Stripped + LTO release builds for deployment.
- Lazy iteration; only collect when multiple passes needed.
- Two-pass iteration over short collections preferred to collecting into `Vec`
  when both `.count()` and `.any()` are needed.

---

## Compatibility and review

The checked-in workflows do not run `cargo-semver-checks`. For `src/` changes,
release hygiene checks the changelog and, when the version moves, its ordering;
it does not prove Rust API compatibility. Version changes trigger the release checks even
without a source change.
For public API changes, identify affected consumers and verify their builds and
behavior. Dione's library surface has no external consumers and is not a
compatibility promise. Before relying on that, check that no other
repository's `Cargo.toml` depends on `dione`, and say so in the changelog.
Keep the compile-fail tests that protect verified-action boundaries.

Every PR into `develop` or `main` requires an independent six-lens review and
approval of the final candidate. Any member of `lacuna-constructs`,
`friends-of-lacuna`, or `lacuna-blinkers` is an official reviewer and may
review and approve a PR. The author of a PR cannot review or approve it.
Spread review requests across the official reviewers. Do not send every
request to the same reviewer.
Resolve findings before approval and check the required CI results before
merging. Verify the repository's current branch protection settings separately
before claiming that the server enforces these requirements.
For pre-PR review, consult the group's pinned design principles and review
lenses linked from [docs/pr-ready.md](docs/pr-ready.md).

### Branches, versions, and releases

Work PRs target protected `develop` after the owner creates it (#849). Until
then use `main`. A change under `src/` adds a new entry under the single
`## [Unreleased]` heading. A work PR leaves the package version alone (#1035).
Keep unfinished features off by configuration. Do not start new long-lived
integration branches. Existing integration branches can keep prerelease
counters until they merge; reset the version to the target branch's version
and move their changes under Unreleased before merging.

To release:

1. Fetch both branches. Cut `release/X.Y.Z` from `origin/develop` after it
   includes the last release on `main`.
2. Run `scripts/prepare-release.sh X.Y.Z`. Commit just its changes to
   `Cargo.toml`, `Cargo.lock` and `CHANGELOG.md` as one release commit.
3. Open the release PR into `main`. Hygiene checks that the release commit
   sits on develop history, changes only release metadata and advances
   main's version. After merge, the main push checks the version and
   changelog again, not the release parent (a squash loses that parent).
   The tag job runs only on main. If it fails, re-run the release commit's
   workflow; never tag later source changes as that release.
4. Merge `main` back into `develop` by PR. Keep newer Unreleased entries.
   Use a merge commit or fast-forward for this back-merge, not squash or
   rebase. The next release cut must contain the previous main commit.

### Merging

A member of `lacuna-blinkers` may merge a PR into `develop` without waiting
for the repository owner when the PR has both of these at its exact head
commit:

- An official approval from someone other than the author, with a six-lens
  receipt in the review body.
- Green required CI.

These PRs into `develop` wait for the repository owner even when reviewed and
green:

- A change to a persisted storage format.
- A wire or MCP protocol change that existing peers can see.
- A change that publishes or deploys anything.

The repository owner decides every merge into `main`, including the release
PR.

### Blocking review findings

A blocking review finding must say how the problem actually happens: the
input, the order of events, or the state that triggers it. A rare
interleaving does not block a merge. Record it in the PR's known gaps or
limits, with the manual steps that recover from it.

### Changes that break stored data

A PR that breaks an existing persisted format ships its migration in the same
PR. Test the migration against data written by the previous release. The PR
reports the source revision that wrote that data and the test results.

---

## Task completion checklist

After every code change, run these steps in order:

1. `cargo xfmt` — format all code.
2. `cargo clippy -- -W clippy::all` — fix all warnings.
3. `cargo nextest run` — all tests must pass.
4. `cargo build --release` — confirm release build succeeds.
5. Commit and push.

Do **not** consider a change complete until all steps pass.
