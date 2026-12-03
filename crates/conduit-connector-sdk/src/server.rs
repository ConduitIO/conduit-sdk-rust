//! The plugin process: go-plugin handshake, gRPC server, shutdown.
//!
//! Conduit launches the binary with a clean environment plus go-plugin's
//! variables (`conduit-connector-protocol` `pconnector/client/client.go`,
//! `go-plugin` v1.8.0 `client.go`). The process must, in order:
//!
//! 1. check `CONDUIT_PLUGIN_MAGIC_COOKIE` and exit with a message on stderr if
//!    it is wrong (someone ran the binary by hand);
//! 2. pick protocol version 3 from `PLUGIN_PROTOCOL_VERSIONS`, or exit naming
//!    the minimum Conduit version (v0.21) if it is not offered;
//! 3. listen on `127.0.0.1` and print exactly one line to stdout,
//!    `1|3|tcp|<address>|grpc|` (`go-plugin` `server.go`), before anything
//!    else is written there;
//! 4. serve the connector services, `grpc.health.v1.Health` reporting service
//!    `plugin` as serving, `plugin.GRPCController` and `plugin.GRPCBroker`.
//!    `plugin.GRPCStdio` is not served; go-plugin treats it as optional.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use conduit_protocol::connector::v3::destination_plugin_server::DestinationPluginServer;
use conduit_protocol::connector::v3::source_plugin_server::SourcePluginServer;
use conduit_protocol::connector::v3::specifier::specify;
use conduit_protocol::connector::v3::specifier_plugin_server::{
    SpecifierPlugin, SpecifierPluginServer,
};
use conduit_protocol::plugin::grpc_broker_server::{GrpcBroker, GrpcBrokerServer};
use conduit_protocol::plugin::grpc_controller_server::{GrpcController, GrpcControllerServer};
use conduit_protocol::plugin::{ConnInfo, Empty};
use futures_util::{Stream, StreamExt};
use std::pin::Pin;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};

use crate::config::{Config, parameters_to_proto};
use crate::destination::{Destination, DestinationService};
use crate::guard::{Options, Poison};
use crate::source::{Source, SourceService};

/// go-plugin handshake values shared with Conduit
/// (`conduit-connector-protocol` `pconnector/pconnector.go`).
const MAGIC_COOKIE_KEY: &str = "CONDUIT_PLUGIN_MAGIC_COOKIE";
const MAGIC_COOKIE_VALUE: &str = "204e8e812c3a1bb73b838928c575b42a105dd2e9aa449be481bc4590486df53f";
/// The only connector protocol version this SDK speaks.
const PROTOCOL_VERSION: u32 = 3;
/// go-plugin's own core protocol version.
const CORE_PROTOCOL_VERSION: u32 = 1;
/// The service name go-plugin's client health-checks.
const HEALTH_SERVICE: &str = "plugin";
/// How long the process takes at most to exit once shutdown begins. go-plugin
/// waits 2s after `GRPCController.Shutdown` returns before it kills the
/// process, so this stays under that.
const SHUTDOWN_BUDGET: Duration = Duration::from_millis(1500);
/// HTTP/2 receive window per stream: how many bytes Conduit may send on one
/// Run stream before the plugin reads them. 64 KiB, the gRPC-Go default.
const STREAM_WINDOW: u32 = 64 * 1024;
/// HTTP/2 receive window for the connection. h2 (0.4.21 and later) closes a
/// connection with ENHANCE_YOUR_CALM ("too_many_data_frames") when the small
/// DATA frames buffered and not yet read exceed a budget of half this window,
/// charging each frame under 256 bytes up to 251. Conduit sends one small
/// frame per record when records trickle in, and a destination that syncs
/// each write reads them slowly, so with hyper's defaults (1 MiB windows) a
/// healthy pipeline was disconnected. With a 64 KiB stream window at most
/// 65536 / 5 frames (5 bytes is the smallest gRPC message) are buffered per
/// stream, charging under 3.3 MB; a 16 MiB connection window gives an 8 MiB
/// budget, enough for the two Run streams a plugin process can have.
const CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;

/// What a connector tells Conduit about itself.
#[derive(Debug, Clone, Default)]
pub struct Specification {
    /// The plugin name, for example `generator`.
    pub name: String,
    /// One sentence.
    pub summary: String,
    /// Longer, README-like text.
    pub description: String,
    /// Semantic version with a `v` prefix, for example `v0.1.0`.
    pub version: String,
    /// Who maintains the connector.
    pub author: String,
}

struct Specifier {
    spec: conduit_protocol::connector::v3::Specification,
}

#[tonic::async_trait]
impl SpecifierPlugin for Specifier {
    async fn specify(
        &self,
        _: Request<specify::Request>,
    ) -> Result<Response<specify::Response>, Status> {
        Ok(Response::new(specify::Response {
            specification: Some(self.spec.clone()),
        }))
    }
}

struct Controller {
    shutdown: CancellationToken,
}

#[tonic::async_trait]
impl GrpcController for Controller {
    async fn shutdown(&self, _: Request<Empty>) -> Result<Response<Empty>, Status> {
        // Return at once: the process stops within SHUTDOWN_BUDGET whatever
        // connector code is doing (go-plugin's Kill waits on this call with no
        // deadline of its own).
        tracing::debug!("GRPCController.Shutdown received");
        self.shutdown.cancel();
        Ok(Response::new(Empty {}))
    }
}

/// Conduit uses no brokered services. The stub keeps the broker stream open
/// until the client closes it and never offers a connection.
struct Broker;

#[tonic::async_trait]
impl GrpcBroker for Broker {
    type StartStreamStream = Pin<Box<dyn Stream<Item = Result<ConnInfo, Status>> + Send>>;

    async fn start_stream(
        &self,
        req: Request<Streaming<ConnInfo>>,
    ) -> Result<Response<Self::StartStreamStream>, Status> {
        let mut inbound = req.into_inner();
        let out =
            async_stream_drain(async move { while let Some(Ok(_)) = inbound.next().await {} });
        Ok(Response::new(out))
    }
}

/// A stream that yields nothing and ends when `fut` completes.
fn async_stream_drain(
    fut: impl std::future::Future<Output = ()> + Send + 'static,
) -> Pin<Box<dyn Stream<Item = Result<ConnInfo, Status>> + Send>> {
    Box::pin(futures_util::stream::once(fut).filter_map(|()| async { None }))
}

/// Serves a connector with a source and a destination. Call it from `main`
/// and return its exit code; it returns when Conduit shuts the plugin down.
///
/// Use [`serve_source`] or [`serve_destination`] for a connector with one
/// side, or pass [`NoSource`](crate::NoSource) /
/// [`NoDestination`](crate::NoDestination) here to set [`Options`].
pub fn serve<S: Source, D: Destination>(spec: Specification, opts: Options) -> ExitCode {
    crate::log::init();
    // Refuse bad options before the handshake: the author sees the error
    // whether the binary is started by hand or by Conduit (which logs the
    // plugin's stderr and reports the failed launch).
    if let Err(e) = opts.validate() {
        eprintln!("conduit-connector-sdk: {e}");
        return ExitCode::FAILURE;
    }
    if let Err(code) = check_handshake_env() {
        return code;
    }
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("conduit-connector-sdk: cannot start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = rt.block_on(run::<S, D>(spec, opts));
    // Do not wait for tasks stuck in connector code: the budget is spent.
    rt.shutdown_timeout(Duration::from_millis(100));
    code
}

/// Serves a connector that only has a source, with [`Options::default`].
pub fn serve_source<S: Source>(spec: Specification) -> ExitCode {
    serve_source_with::<S>(spec, Options::default())
}

/// Serves a connector that only has a source, with the given options, for
/// example a longer [`Options::stop_read_grace`]:
///
/// ```no_run
/// # use conduit_connector_sdk::*;
/// # fn run<S: Source>() -> std::process::ExitCode {
/// let opts = Options {
///     stop_read_grace: std::time::Duration::from_secs(30),
///     ..Options::default()
/// };
/// serve_source_with::<S>(Specification::default(), opts)
/// # }
/// ```
pub fn serve_source_with<S: Source>(spec: Specification, opts: Options) -> ExitCode {
    serve::<S, crate::destination::NoDestination>(spec, opts)
}

/// Serves a connector that only has a destination, with [`Options::default`].
pub fn serve_destination<D: Destination>(spec: Specification) -> ExitCode {
    serve_destination_with::<D>(spec, Options::default())
}

/// Serves a connector that only has a destination, with the given options.
pub fn serve_destination_with<D: Destination>(spec: Specification, opts: Options) -> ExitCode {
    serve::<crate::source::NoSource, D>(spec, opts)
}

fn check_handshake_env() -> Result<(), ExitCode> {
    if std::env::var(MAGIC_COOKIE_KEY).as_deref() != Ok(MAGIC_COOKIE_VALUE) {
        eprintln!(
            "This binary is a Conduit connector plugin. It is not meant to be run directly: \
             Conduit starts it. Put it in Conduit's connectors directory \
             (connectors.path) and reference it from a pipeline."
        );
        return Err(ExitCode::FAILURE);
    }
    let offered = std::env::var("PLUGIN_PROTOCOL_VERSIONS").unwrap_or_default();
    let v3 = offered
        .split(',')
        .any(|v| v.trim().parse::<u32>() == Ok(PROTOCOL_VERSION));
    if !v3 {
        eprintln!(
            "conduit-connector-sdk: Conduit offered connector protocol versions [{offered}], \
             but this connector speaks only version {PROTOCOL_VERSION}. \
             Upgrade Conduit to v0.21 or later (v0.22 or later for ordered destination acks)."
        );
        return Err(ExitCode::FAILURE);
    }
    Ok(())
}

async fn bind() -> std::io::Result<TcpListener> {
    // go-plugin's client sets a port range for TCP plugins; honour it when it
    // is a real range, as go-plugin's own server does.
    let min = std::env::var("PLUGIN_MIN_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok());
    let max = std::env::var("PLUGIN_MAX_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok());
    if let (Some(min), Some(max)) = (min, max)
        && max > 0
        && min <= max
    {
        for port in min..=max {
            if let Ok(l) = TcpListener::bind(("127.0.0.1", port)).await {
                return Ok(l);
            }
        }
        return Err(std::io::Error::other(format!(
            "no free port in PLUGIN_MIN_PORT..PLUGIN_MAX_PORT ({min}..{max})"
        )));
    }
    TcpListener::bind(("127.0.0.1", 0)).await
}

async fn run<S: Source, D: Destination>(spec: Specification, opts: Options) -> ExitCode {
    let listener = match bind().await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("conduit-connector-sdk: cannot listen: {e}");
            return ExitCode::FAILURE;
        }
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("conduit-connector-sdk: cannot read the listen address: {e}");
            return ExitCode::FAILURE;
        }
    };

    let shutdown = CancellationToken::new();
    let poison = Poison::default();
    let max_msg = std::env::var("CONDUIT_CONNECTOR_MAX_RECEIVE_RECORD_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0);

    let (health, health_svc) = tonic_health::server::health_reporter();
    health
        .set_service_status(HEALTH_SERVICE, tonic_health::ServingStatus::Serving)
        .await;

    let spec = conduit_protocol::connector::v3::Specification {
        name: spec.name,
        summary: spec.summary,
        description: spec.description,
        version: spec.version,
        author: spec.author,
        source_params: if S::IMPLEMENTED {
            parameters_to_proto(S::Config::parameters())
        } else {
            BTreeMap::new()
        },
        destination_params: if D::IMPLEMENTED {
            parameters_to_proto(D::Config::parameters())
        } else {
            BTreeMap::new()
        },
    };

    let mut router = tonic::transport::Server::builder()
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .add_service(health_svc)
        .add_service(GrpcControllerServer::new(Controller {
            shutdown: shutdown.clone(),
        }))
        .add_service(GrpcBrokerServer::new(Broker))
        .add_service(SpecifierPluginServer::new(Specifier { spec }))
        .add_optional_service(S::IMPLEMENTED.then(|| {
            let mut s = SourcePluginServer::new(SourceService::<S>::new(
                opts.clone(),
                poison.clone(),
                shutdown.clone(),
            ));
            if let Some(m) = max_msg {
                s = s.max_decoding_message_size(m);
            }
            s
        }));
    if D::IMPLEMENTED {
        let mut d = DestinationPluginServer::new(DestinationService::<D>::new(
            opts.clone(),
            poison.clone(),
            shutdown.clone(),
        ));
        if let Some(m) = max_msg {
            d = d.max_decoding_message_size(m);
        }
        router = router.add_service(d);
    }

    // go-plugin reads this one line from stdout; nothing may precede it.
    {
        use std::io::Write;
        let mut out = std::io::stdout().lock();
        let line = format!("{CORE_PROTOCOL_VERSION}|{PROTOCOL_VERSION}|tcp|{addr}|grpc|\n");
        if out
            .write_all(line.as_bytes())
            .and_then(|()| out.flush())
            .is_err()
        {
            eprintln!("conduit-connector-sdk: cannot write the handshake to stdout");
            return ExitCode::FAILURE;
        }
    }
    tracing::info!(protocol = PROTOCOL_VERSION, address = %addr, sdk_version = env!("CARGO_PKG_VERSION"), "plugin listening");

    tokio::spawn(watch_signals(shutdown.clone()));
    #[cfg(unix)]
    tokio::spawn(watch_parent(shutdown.clone()));

    let server = router.serve_with_incoming_shutdown(
        TcpListenerStream::new(listener),
        shutdown.clone().cancelled_owned(),
    );
    tokio::pin!(server);
    tokio::select! {
        res = &mut server => {
            if let Err(e) = res {
                tracing::error!(error = %e, "gRPC server failed");
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        () = shutdown.cancelled() => {
            // Graceful stop of the gRPC server, bounded. Run tasks were
            // cancelled with the same token, so no ack is sent from here on.
            if tokio::time::timeout(SHUTDOWN_BUDGET, &mut server).await.is_err() {
                tracing::warn!(budget = ?SHUTDOWN_BUDGET, "shutdown budget spent; exiting with calls still in progress");
            }
            ExitCode::SUCCESS
        }
    }
}

/// Shuts down when Conduit dies without stopping the plugin (`kill -9`).
///
/// go-plugin's server has no such check (v1.8.0 `server.go`), so a plugin
/// outlives a killed host and keeps its connections, which can keep a
/// resource the restarted pipeline needs (a replication slot, a lock) busy.
/// When the parent process changes, the plugin was orphaned: it takes the
/// same bounded shutdown path as SIGTERM. Nothing is acknowledged after that,
/// so the restarted pipeline replays from Conduit's stored position.
#[cfg(unix)]
async fn watch_parent(shutdown: CancellationToken) {
    let parent = std::os::unix::process::parent_id();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = tick.tick() => {
                if std::os::unix::process::parent_id() != parent {
                    tracing::warn!(parent, "Conduit (the parent process) is gone; shutting down");
                    shutdown.cancel();
                    return;
                }
            }
        }
    }
}

/// SIGTERM starts the same bounded shutdown as `GRPCController.Shutdown`.
/// SIGINT is ignored, as go-plugin's server does: Ctrl-C in a terminal
/// reaches the whole process group, and Conduit stops its plugins itself.
async fn watch_signals(shutdown: CancellationToken) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut term), Ok(mut int)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) else {
            tracing::warn!("cannot install signal handlers");
            return;
        };
        loop {
            tokio::select! {
                _ = term.recv() => {
                    tracing::info!("SIGTERM received; shutting down");
                    shutdown.cancel();
                    return;
                }
                _ = int.recv() => tracing::debug!("SIGINT ignored; Conduit stops the plugin"),
            }
        }
    }
    #[cfg(not(unix))]
    {
        // No SIGTERM here: Conduit stops a plugin with GRPCController.Shutdown.
        drop(shutdown);
        loop {
            if tokio::signal::ctrl_c().await.is_err() {
                return;
            }
            tracing::debug!("Ctrl-C ignored; Conduit stops the plugin");
        }
    }
}
