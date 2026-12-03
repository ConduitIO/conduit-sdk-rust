# Contributing

Thanks for considering a contribution to the Conduit SDK for Rust.

## Tier and review bar

The run loops, the ack and position handling, record conversion and the
protocol code (`crates/conduit-connector-sdk/src/{source,destination,server,guard}.rs`,
`crates/conduit-opencdc`, `crates/conduit-protocol`, `proto/`) are **Tier 1
(data path)** in the ConduitIO org's review taxonomy (see
[`ConduitIO/conduit`'s `CLAUDE.md`](https://github.com/ConduitIO/conduit/blob/main/CLAUDE.md)).
Every connector built on the SDK inherits their behaviour, so:

- A change there needs a design doc or an explicit waiver for small fixes.
  The design is
  [`docs/design-documents/20261203-rust-sdk-preview.md`](https://github.com/ConduitIO/conduit/blob/main/docs/design-documents/20261203-rust-sdk-preview.md)
  in `ConduitIO/conduit`.
- Human maintainer sign-off is required; automated review alone is never
  enough.
- The PR description has a `Risk tier:` line and a failure-mode analysis: what
  could this break, what would show it, how do we roll back.
- Bug fixes ship with the test that would have caught the bug.
- A guard on the data path is marked `// guard: <name> tests=<test>` next to
  its invariant comment, and the named test must fail when the guard is
  removed.

Config, docs, examples and CI are Tier 2 or 3.

## Local setup

Rust 1.98 or later (`rustup`), and Go for the over-the-wire tests.

## Before opening a PR

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace && (cd acceptance/wire && go test -race ./...)
```

Optional, slower: `./acceptance/e2e/run.sh 0.22.0` runs the examples in a
released Conduit and kills it mid-pipeline.

## Generated code

`crates/conduit-protocol/src/gen` is generated from the `.proto` files in
`proto/`, which are pinned to tags in `proto/PINS`. To move a pin:

```bash
# edit proto/PINS
./proto/fetch.sh
cargo run -p codegen
```

Commit the `.proto` files and the generated code together. The `proto-drift`
job regenerates both and fails on any difference.

`testdata/vectors/records.txt` holds records encoded by the Go implementation
(`testdata/vectors/gen`). Regenerate with
`(cd testdata/vectors/gen && go run . > ../records.txt)`.

## Dependencies

Each new dependency is justified in the PR that adds it. `cargo deny` checks
advisories, licences and sources on every PR; `deny.toml`'s advisory `ignore`
list is a baseline that only shrinks, and every entry needs a justification.

## Releases

Every crate shares one version. Preview releases are `0.y.z`: a breaking API
change bumps `y` and comes with a migration note; `z` is fixes only. The MSRV
(latest stable minus two) is raised only in a `y` release.

Publishing to crates.io is **not** done from this repository yet. The crate
names are reserved with 0.0.0 placeholders by a maintainer running
`CRATES_IO_OWNER=<their crates.io login> tools/reserve-crate-names.sh --publish` with their own crates.io token (a rerun skips names ConduitIO already owns and stops on any name someone else owns)
(crates.io requires a token for a crate's first version); trusted publishing
from GitHub Actions is configured after that. Every real release needs a
maintainer's approval.

## Commit style

Conventional commits (`feat:`, `fix:`, `docs:`, `refactor:`, `chore:`),
matching the rest of the ConduitIO org.
