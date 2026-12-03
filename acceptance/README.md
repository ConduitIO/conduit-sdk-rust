# Acceptance

The design ([Rust SDK preview, §4](https://github.com/ConduitIO/conduit/blob/main/docs/design-documents/20261203-rust-sdk-preview.md#4-acceptance-plan))
says Rust connectors prove they are connectors by passing the **Go acceptance
suite v2, run against the compiled binary over gRPC**: one suite for every
language, no Rust port of it.

**That cannot run yet.** This directory holds what runs today and the exact
list of what is missing.

## What runs in CI today

| Job | What it checks |
| --- | --- |
| `wire` ([`wire/`](wire)) | The example binaries driven by `conduit-connector-protocol` v0.12.1 `pconnector/client`, the go-plugin client Conduit itself uses: handshake and version negotiation, Specify, source read → ack → Stop (last position) → Teardown, resume after a stored position, an unexpected ack failing closed, SIGKILL and resume, destination ordered acks and durable writes, many small requests against a slow writer, config errors, bounded shutdown, and that go-plugin parses the plugin's log lines. |
| `conduit-e2e` ([`e2e/run.sh`](e2e/run.sh)) | `generator-source` → `file-destination` in released Conduit v0.21.0 and v0.22.0, with Conduit SIGKILLed mid-pipeline and restarted: every position arrives (duplicates allowed), no plugin process outlives Conduit. |
| `test` | Unit and property tests of the run loops (`proptest`: destination acks form a prefix, one per record, written-only), record round trips, and the Go-encoded record vectors in `testdata/vectors`. |

These are evidence, not the suite. They do not replace a single case of it.

## What is missing for suite v2 over the wire

Checked against `conduit-connector-sdk` v0.18.1 (suite revision 2.0.1):

1. **No way to give the suite a launched binary.** `openSrc` and `openDest`
   (`acceptance_v2_harness.go`) always build the plugin in process:
   `NewSourcePlugin(a.driver.Connector().NewSource(), ...)` and
   `NewDestinationPlugin(a.driver.Connector().NewDestination(), ...)`. A driver
   option is needed that returns `pconnector.SourcePlugin` /
   `pconnector.DestinationPlugin` from `pconnector/client` (one process per
   session), as design §4 step 1 describes.
2. **Ack observation is in-process only.** `ackWatcher` wraps the connector's
   Go `Source` to learn when `Ack` returned (`waitAckProcessed`). A binary
   gives no such signal. The seam has to pick a replacement (a bounded wait
   with a weaker claim, or a test-only signal in the protocol) and say which
   claims it weakens.
3. **Crash is simulated, not real.** `crash`/`kill` cancel the Run context and
   close the in-memory stream; `AcceptanceProcessDeathDriver` is the hook for
   anything more. Over the wire the runner should SIGKILL the plugin process
   (go-plugin knows its pid) and start a new one.
4. **Some cases call the Go API directly.** SRC-08 (`testSrcContextCancel`)
   creates `Connector().NewSource()` and calls `Open`/`Read` on the Go
   interface, and four cases call `verifyGoleaks`. These need an over-the-wire
   equivalent or a "not applicable to standalone" outcome in the report.
5. **Report fields assume a Go test binary**: `TestBinarySHA256`, `Build`
   (Go build settings), the connector name and version from
   `NewSpecification` (over the wire: the Specify RPC). The report also needs
   the `transport` field (`in_process` | `standalone`) from the design, which
   may need a suite revision bump; that is decided in the seam PR.
6. **No runner command.** `cmd/acceptance-runner` (design §4 step 2), taking a
   fixture file with the binary, source and destination configs and the
   capability claims, does not exist.
7. **No kitchen-sink connector** here yet (config-driven failure injection:
   fail at record k, block for T, slow acks, position format). It is the next
   PR in this repository and needs nothing from the seam.
8. **Revision.** Decided: the preview is held to suite revision **2.0.0**
   ([`SUITE`](SUITE); `conduit-connector-sdk` v0.16.0), because revision 2.0.1
   turns source schema extraction on and the preview emits no schema metadata.
   Schema extraction is a follow-up. The seam (items 1–6) lands in a newer
   `conduit-connector-sdk`, so the runner must be able to run the 2.0.0 case
   set (or the seam is backported to a v0.16.x release); that is part of the
   seam PR.

Items 1–6 are the Phase 1 seam in `ConduitIO/conduit-connector-sdk` (Tier 2).
When it ships, the `wire` job gains a step that runs the runner against both
examples and the kitchen-sink, pinned to a released `conduit-connector-sdk`,
and a failing case blocks the PR.
