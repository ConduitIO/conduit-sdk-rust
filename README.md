# Conduit SDK for Rust

Build [Conduit](https://conduit.io) connectors in Rust.

> **Preview.** The API can change between `0.y` releases, and no crate is
> published to crates.io yet. No connector built with this SDK is certified
> against the acceptance suite v2 yet (see [acceptance/](acceptance)). Connectors only: the processor crate
> (`conduit-processor-sdk`, WASM on the processor ABI v1) comes in a later
> release.

A connector built with this SDK is a standalone binary that Conduit starts and
talks to over gRPC, using connector protocol **v3**. It needs **Conduit v0.21
or later** (v0.22 or later for the destination's ordered acknowledgments to be
honoured; see [COMPATIBILITY.md](COMPATIBILITY.md)) and **Rust 1.98 or later**.

## Crates

| Crate | What it is |
| --- | --- |
| `conduit-connector-sdk` | `Source` and `Destination` traits, `#[derive(Config)]`, `serve_*` functions. The one you depend on. |
| `conduit-opencdc` | `Record`, `Data`, `Value` (lossless: int64, uint64, decimal, bytes and double stay distinct), `Position`. No tokio; builds for `wasm32-wasip1`. |
| `conduit-sdk-macros` | The `Config` derive. Use it through `conduit-connector-sdk`. |
| `conduit-protocol` | Generated protobuf and gRPC code. Internal. |

## A source in one file

```rust
use conduit_connector_sdk::{
    Config, ConnectorError, Data, Position, Record, Source, SourceAcker, SourceReader,
    Specification, serve_source,
};

#[derive(Config)]
struct Cfg {
    /// How many records to produce.
    #[config(default = "10")]
    count: u64,
}

struct Counter { count: u64 }
struct Reader { next: u64, count: u64 }
struct Acker;

impl Source for Counter {
    type Config = Cfg;
    type Reader = Reader;
    type Acker = Acker;

    fn new(cfg: Cfg) -> Result<Self, ConnectorError> {
        Ok(Counter { count: cfg.count })
    }

    // `position` is the last position Conduit stored. Resume right after it.
    async fn open(self, position: Option<Position>) -> Result<(Reader, Acker), ConnectorError> {
        let next = match position {
            None => 0,
            Some(p) => std::str::from_utf8(p.as_bytes()).ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| ConnectorError::new("not a counter position"))? + 1,
        };
        Ok((Reader { next, count: self.count }, Acker))
    }
}

impl SourceReader for Reader {
    async fn read(&mut self, max: usize) -> Result<Vec<Record>, ConnectorError> {
        let mut out = Vec::new();
        while self.next < self.count && out.len() < max {
            let n = self.next.to_string();
            out.push(Record::create(n.clone(), None, Data::Raw(n.into_bytes())));
            self.next += 1;
        }
        Ok(out) // empty: the SDK backs off and calls again
    }
}

impl SourceAcker for Acker {
    async fn ack(&mut self, _position: Position) -> Result<(), ConnectorError> {
        Ok(()) // commit upstream here, in order
    }
}

fn main() -> std::process::ExitCode {
    serve_source::<Counter>(Specification {
        name: "counter".into(),
        summary: "Counts.".into(),
        version: "v0.1.0".into(),
        ..Default::default()
    })
}
```

Build it, copy the binary into Conduit's connectors directory
(`--connectors.path`) and reference it by its specification name:

```yaml
version: "2.2"
pipelines:
  - id: counter-to-file
    status: running
    connectors:
      - id: src
        type: source
        plugin: standalone:counter
        settings:
          count: "1000"
```

Full examples: [`examples/generator-source`](examples/generator-source) and
[`examples/file-destination`](examples/file-destination).

## What the SDK guarantees, and what it needs from you

The SDK runs the protocol: the go-plugin handshake, the Run streams, Stop,
Teardown and shutdown. It keeps these guarantees for every connector built on
it:

- **Destination:** a record is acknowledged only after `write` returned for
  it, once, in the order records arrived. The SDK declares `ordered_acks`. If
  `write` returns `BatchError { written: n, .. }`, only the first `n` records
  are acknowledged as written and the rest get the error.
- **Source:** `ack` is called once per position, in the order records were
  read, only after Conduit stored the position. An acknowledgment for a
  position that is not the next one sent ends the stream with an error instead
  of reaching your code. Stop returns the position of the last record actually
  sent.
- **Values** keep their exact kind across the wire. A value the SDK cannot
  represent is refused, never coerced.
- **Panics** in connector code become a `plugin.panic` error and the plugin
  refuses further calls. **Shutdown** completes within a fixed budget whatever
  your code is doing, and the plugin exits if Conduit is killed.

Your side of the contract:

1. **`write` returns `Ok` only when the records are durable** in the target.
2. **Resume from the position `open` receives**, never from an offset you
   committed upstream: that offset can lag behind Conduit's. After a crash the
   records in between are read again; delivery is at-least-once.
3. **Keep `ack` cheap.** Record the position and commit it upstream
   asynchronously, in order. Conduit throttles the pipeline to your ack rate.
4. **Return from `read` soon** when nothing is available (an empty `Vec` or
   `ConnectorError::backoff_retry()`). Stop gives a read in progress a grace
   period, 10 seconds by default, then cancels it (see below).
5. **Never put record data or secrets in error messages**; they reach logs and
   the API.

### Stop and a read in progress

When Conduit stops a source, no new `read` starts. A `read` already running
gets `Options::stop_read_grace` (default 10 seconds) to return; its records are
then sent and Stop reports the last one. If it is still running when the grace
ends, the SDK drops it at its next `.await`. Those records were never sent, so
no position moves past them and they are read again after the restart, from
Conduit's stored position. Set the grace with `serve_source_with`:

```rust,ignore
use std::time::Duration;
use conduit_connector_sdk::{Options, serve_source_with};

serve_source_with::<MySource>(spec, Options {
    stop_read_grace: Duration::from_secs(30),
    ..Options::default()
})
```

Raise it for a `read` that blocks for long and is not safe to cancel; lower it
(down to zero) for a cancellation-safe `read` to make Stop prompt. It may not
exceed 5 minutes (`MAX_STOP_READ_GRACE`): a larger value makes the plugin exit
at start with `plugin.options.invalid`, because Conduit puts no deadline on
Stop and the pipeline could otherwise never stop. A `read`
that deletes data upstream before returning it loses the records of a
cancelled read, and loses them on any crash too: don't write one.

Errors carry a stable reason (`plugin.config.missing`, `plugin.source.read`,
...) in the message and in a `google.rpc.ErrorInfo` detail. The reasons are
listed in `conduit_connector_sdk::error::reason`.

## Not in the preview

- Processors (WASM, ABI v1): next release.
- Schema extraction and encoding (`sdk.schema.*`): records cross without schema
  metadata.
- SDK-side destination batching (`sdk.batch.*`): Conduit already batches.
- The connector-utilities schema service client.
- `conduit connector new --lang rust`: waits for the crates to be published.

## Testing

`cargo test --workspace` runs the unit and property tests. The over-the-wire
tests in [`acceptance/`](acceptance) drive the example binaries with the Go
client Conduit uses, and run them in released Conduit with a `kill -9` in the
middle. [`acceptance/README.md`](acceptance/README.md) explains how this
relates to the Go acceptance suite v2 and what is still missing.

## Publishing

Nothing is published yet (`publish = false` in `Cargo.toml`). The first
release, and reserving the crate names on crates.io, needs a maintainer's
approval; see [CONTRIBUTING.md](CONTRIBUTING.md#releases).

## License

Apache-2.0. See [LICENSE](LICENSE).
