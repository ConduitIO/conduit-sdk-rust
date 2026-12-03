# Compatibility

| SDK version | Connector protocol offered | Minimum Conduit | Notes |
| --- | --- | --- | --- |
| 0.1.x (unreleased) | v3 only | v0.21.0 | v0.22.0 depends on protocol v0.12.0, which added `ordered_acks`; v0.21.x depends on v0.11.1, which predates the field, so the destination's declaration has no effect there |

The SDK offers protocol v3 and nothing else. Against a Conduit that does not
offer v3 (before v0.21) the plugin exits at launch with a message naming the
minimum version.

CI runs the example connectors in Conduit v0.21.0 and v0.22.0
(`acceptance/e2e/run.sh`).

Pinned protocol sources (`proto/PINS`):

| Source | Tag |
| --- | --- |
| `ConduitIO/conduit-connector-protocol` (`connector/v3`) | v0.12.1 |
| `ConduitIO/conduit-commons` (`opencdc/v2`, `config/v1`) | v0.13.1 |
| `hashicorp/go-plugin` (`GRPCController`, `GRPCBroker`, `GRPCStdio`) | v1.8.0 |

When `conduit-connector-protocol` adds a protocol version, the SDK adds it
within one minor release and keeps v3 until Conduit removes it under the
announce → warn → remove policy.
