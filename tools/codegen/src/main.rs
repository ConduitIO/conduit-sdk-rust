//! Regenerates the committed protocol code.
//!
//! Run from the repository root with `cargo run -p codegen`. It compiles the
//! pinned `.proto` files under `proto/` with `protox` (a protobuf compiler in
//! pure Rust, so no `protoc` is needed) and writes prost and tonic code to
//! `crates/conduit-protocol/src/gen`. The `proto-drift` CI job runs this and
//! fails on any diff.

use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let proto = root.join("proto");
    let out = root.join("crates/conduit-protocol/src/gen");

    let files = [
        "connector/v3/source.proto",
        "connector/v3/destination.proto",
        "connector/v3/specifier.proto",
        "opencdc/v2/opencdc.proto",
        "config/v1/parameter.proto",
        "internal/plugin/grpc_controller.proto",
        "internal/plugin/grpc_broker.proto",
        "internal/plugin/grpc_stdio.proto",
    ];
    let includes = [
        proto.join("ConduitIO/conduit-connector-protocol"),
        proto.join("ConduitIO/conduit-commons"),
        proto.join("hashicorp/go-plugin"),
    ];
    let fds = protox::compile(files, includes)?;

    std::fs::create_dir_all(&out)?;
    for entry in std::fs::read_dir(&out)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "rs") {
            std::fs::remove_file(path)?;
        }
    }

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        // Sorted maps make encoding deterministic: the same record always
        // encodes to the same bytes, which is what the record vectors compare.
        .btree_map(".")
        // Clients and servers need tonic; the message types alone must build
        // for wasm32-wasip1 (the processor SDK), so they sit behind a feature.
        .client_mod_attribute(".", "#[cfg(feature = \"grpc\")]")
        .server_mod_attribute(".", "#[cfg(feature = \"grpc\")]")
        .out_dir(&out)
        .compile_fds(fds)?;
    Ok(())
}
