# Changelog

All notable changes to the crates in this workspace. One version covers every
crate. While the SDK is `0.y`, a breaking change bumps `y` and comes with a
migration note.

## Unreleased

### Added

- Workspace with `conduit-opencdc`, `conduit-protocol`, `conduit-sdk-macros`
  and `conduit-connector-sdk` (connectors only; the processor crate follows).
- Connector protocol v3 code generated from pinned sources (`proto/PINS`).
- `Source` (split `SourceReader`/`SourceAcker`) and `Destination` traits,
  `serve_source`/`serve_destination`/`serve`, go-plugin handshake, bounded
  shutdown, JSON logs on stderr.
- `#[derive(Config)]` with the Go SDK's validation rules.
- Example connectors `generator-source` and `file-destination`.
- `serve_source_with` and `serve_destination_with` to pass `Options`, and
  `DEFAULT_STOP_READ_GRACE`. `Options::stop_read_grace` (default 10s) is how
  long Stop waits for a `read` in progress before cancelling it; values above
  `MAX_STOP_READ_GRACE` (5 minutes) are refused at start with
  `plugin.options.invalid`.
- `acceptance/SUITE`: the preview is held to acceptance suite revision 2.0.0.
