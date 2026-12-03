//! Destination connectors: the trait a connector implements and the protocol
//! adapter that drives it.
//!
//! # Ack semantics (`ordered_acks`)
//!
//! The SDK declares `ordered_acks` in its Open response and keeps the promise
//! the protocol attaches to it:
//!
//! - One task reads Run requests one at a time, in order, and calls
//!   [`Destination::write`] once per request. The next request is read only
//!   after the previous one's acknowledgments are queued, so acknowledgments
//!   always form a prefix of the records received.
//! - A record is acknowledged as written only after `write` returned for its
//!   batch (invariant 1). If `write` fails with [`BatchError`], the first
//!   `written` records are acknowledged as written and every other record of
//!   the batch gets the error as its one acknowledgment.
//! - Each record gets at most one acknowledgment. Once Teardown has begun, or
//!   the Run stream has ended, nothing more is acknowledged; records not
//!   acknowledged by then stay unacknowledged and Conduit redelivers them.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use conduit_opencdc::Record;
use conduit_protocol::connector::v3::destination::{
    configure, lifecycle, open, run, stop, teardown,
};
use conduit_protocol::connector::v3::destination_plugin_server::DestinationPlugin;
use futures_util::{Stream, StreamExt};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::config::{self, Config, ConfigMap};
use crate::error::{BatchError, ConnectorError, connector_status, reason, status};
use crate::guard::{Options, Poison, contain};

/// A destination connector: writes records to a system.
pub trait Destination: Sized + Send + 'static {
    /// The configuration, usually `#[derive(Config)]`.
    type Config: Config;

    /// Whether the binary serves a destination. Only [`NoDestination`] sets it
    /// to false.
    #[doc(hidden)]
    const IMPLEMENTED: bool = true;

    /// Creates the destination from a validated configuration. Return
    /// [`ConnectorError::invalid_config`] to refuse a configuration the
    /// parameter validations cannot express. Do not connect yet.
    fn new(config: Self::Config) -> Result<Self, ConnectorError>;

    /// Connects to the target.
    fn open(&mut self) -> impl Future<Output = Result<(), ConnectorError>> + Send;

    /// Writes a batch, in order.
    ///
    /// Return `Ok(())` only once every record is durable in the target
    /// (invariant 1: the SDK acknowledges them to Conduit as soon as this
    /// returns, and Conduit may then acknowledge them upstream). If only the
    /// first `n` records are durable, return `BatchError { written: n, .. }`.
    fn write(&mut self, records: &[Record]) -> impl Future<Output = Result<(), BatchError>> + Send;

    /// Releases resources. Called once; no `write` runs during or after it.
    fn teardown(&mut self) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        async { Ok(()) }
    }

    /// Called after `new` and before `open`, the first time the connector runs
    /// in a pipeline.
    fn on_created(&mut self) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        async { Ok(()) }
    }

    /// Called after `new` and before `open` when the configuration changed
    /// since the last run. `previous` is the old raw configuration.
    fn on_updated(
        &mut self,
        previous: &ConfigMap,
    ) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        let _ = previous;
        async { Ok(()) }
    }

    /// Called when the connector was deleted, on a fresh process with no other
    /// call before it.
    fn on_deleted(config: ConfigMap) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        let _ = config;
        async { Ok(()) }
    }
}

type RunTx = mpsc::Sender<Result<run::Response, Status>>;

/// Closed once Teardown begins. Every acknowledgment is sent while holding
/// the lock and only if the gate is open, so none can follow Teardown.
#[derive(Default)]
struct AckGate(StdMutex<bool>);

impl AckGate {
    fn close(&self) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
    }

    /// Sends `msg` through `permit` unless the gate is closed. Returns false
    /// if it was closed.
    fn send(
        &self,
        permit: mpsc::Permit<'_, Result<run::Response, Status>>,
        msg: run::Response,
    ) -> bool {
        let closed = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // guard: no-ack-after-teardown tests=no_ack_after_teardown_begins
        // ordered_acks: once Teardown has begun the plugin sends no further
        // acks; the records stay unacked and Conduit redelivers them.
        if *closed {
            return false;
        }
        permit.send(Ok(msg));
        true
    }
}

struct Running {
    gate: Arc<AckGate>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
    /// Position of the last record whose `write` returned (acked or nacked).
    done: watch::Receiver<Option<Vec<u8>>>,
}

enum State<D> {
    New,
    Configured(D),
    Opened(Arc<Mutex<D>>),
    Running(Arc<Mutex<D>>, Running),
    TornDown,
}

impl<D> State<D> {
    fn name(&self) -> &'static str {
        match self {
            State::New => "new",
            State::Configured(_) => "configured",
            State::Opened(_) => "opened",
            State::Running(..) => "running",
            State::TornDown => "torn down",
        }
    }
}

/// The gRPC `DestinationPlugin` service for `D`.
pub(crate) struct DestinationService<D: Destination> {
    state: Mutex<State<D>>,
    poison: Poison,
    opts: Options,
    shutdown: CancellationToken,
}

impl<D: Destination> DestinationService<D> {
    pub(crate) fn new(opts: Options, poison: Poison, shutdown: CancellationToken) -> Self {
        Self {
            state: Mutex::new(State::New),
            poison,
            opts,
            shutdown,
        }
    }
}

fn wrong_state(call: &str, state: &str) -> Status {
    status(
        Code::FailedPrecondition,
        reason::STATE,
        format!("{call} is not allowed in state {state}"),
    )
}

#[tonic::async_trait]
impl<D: Destination> DestinationPlugin for DestinationService<D> {
    async fn configure(
        &self,
        req: Request<configure::Request>,
    ) -> Result<Response<configure::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        if !matches!(*st, State::New | State::Configured(_)) {
            return Err(wrong_state("Configure", st.name()));
        }
        let cfg = config::parse::<D::Config>(&req.into_inner().config)
            .map_err(|e| crate::error::config_status(&e))?;
        let dest = contain(&self.poison, "Destination::new", async { D::new(cfg) })
            .await?
            .map_err(|e| connector_status(reason::CONFIG_INVALID, &e))?;
        *st = State::Configured(dest);
        Ok(Response::new(configure::Response {}))
    }

    async fn open(&self, _: Request<open::Request>) -> Result<Response<open::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        // Check before taking the state out, so a call in the wrong state
        // leaves it untouched.
        if !matches!(*st, State::Configured(_)) {
            return Err(wrong_state("Open", st.name()));
        }
        let State::Configured(mut dest) = std::mem::replace(&mut *st, State::New) else {
            return Err(wrong_state("Open", "unknown"));
        };
        tracing::info!(
            protocol = 3,
            sdk_version = env!("CARGO_PKG_VERSION"),
            ordered_acks = true,
            "opening destination"
        );
        contain(&self.poison, "Destination::open", dest.open())
            .await?
            .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        *st = State::Opened(Arc::new(Mutex::new(dest)));
        // ordered_acks: the run loop below keeps the prefix guarantee (one
        // writer, requests in order, one ack per record, none after Teardown).
        Ok(Response::new(open::Response { ordered_acks: true }))
    }

    type RunStream = Pin<Box<dyn Stream<Item = Result<run::Response, Status>> + Send + 'static>>;

    async fn run(
        &self,
        req: Request<Streaming<run::Request>>,
    ) -> Result<Response<Self::RunStream>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        if !matches!(*st, State::Opened(_)) {
            return Err(wrong_state("Run", st.name()));
        }
        let State::Opened(dest) = std::mem::replace(&mut *st, State::New) else {
            return Err(wrong_state("Run", "unknown"));
        };
        let (tx, rx) = mpsc::channel(1);
        let running = start_run(
            dest.clone(),
            req.into_inner(),
            tx,
            self.poison.clone(),
            self.shutdown.child_token(),
        );
        *st = State::Running(dest, running);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn stop(&self, req: Request<stop::Request>) -> Result<Response<stop::Response>, Status> {
        self.poison.check()?;
        let last = req.into_inner().last_position;
        let mut done = {
            let st = self.state.lock().await;
            match &*st {
                State::Running(_, r) => r.done.clone(),
                State::Opened(_) if last.is_empty() => {
                    return Ok(Response::new(stop::Response {}));
                }
                other => return Err(wrong_state("Stop", other.name())),
            }
        };
        if last.is_empty() {
            // Conduit sent no records: there is nothing to wait for.
            return Ok(Response::new(stop::Response {}));
        }
        // Writes are not buffered by the SDK, so once the last record's write
        // returned there is nothing left to flush.
        let reached = tokio::time::timeout(
            self.opts.stop_timeout,
            done.wait_for(|p| p.as_deref() == Some(last.as_slice())),
        )
        .await;
        match reached {
            Ok(Ok(_)) => Ok(Response::new(stop::Response {})),
            Ok(Err(_)) => Err(status(
                Code::Aborted,
                reason::DESTINATION_STOP_TIMEOUT,
                "the Run stream ended before the last record was written; the records after the last acknowledged one stay unacknowledged",
            )),
            Err(_) => Err(status(
                Code::DeadlineExceeded,
                reason::DESTINATION_STOP_TIMEOUT,
                format!(
                    "the last record was not written within {:?}; the records after the last acknowledged one stay unacknowledged",
                    self.opts.stop_timeout
                ),
            )),
        }
    }

    async fn teardown(
        &self,
        _: Request<teardown::Request>,
    ) -> Result<Response<teardown::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        let dest = match std::mem::replace(&mut *st, State::TornDown) {
            State::Running(dest, mut r) => {
                // From here on no acknowledgment is sent (ordered_acks).
                r.gate.close();
                r.cancel.cancel();
                if tokio::time::timeout(self.opts.teardown_timeout, &mut r.task)
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        timeout = ?self.opts.teardown_timeout,
                        "write did not return within the teardown timeout; abandoning it, its records stay unacknowledged"
                    );
                    r.task.abort();
                    let _ = tokio::time::timeout(Duration::from_secs(1), &mut r.task).await;
                }
                Some(dest)
            }
            State::Opened(dest) => Some(dest),
            State::Configured(_) | State::New | State::TornDown => None,
        };
        if let Some(dest) = dest {
            let Ok(mut d) = tokio::time::timeout(self.opts.teardown_timeout, dest.lock()).await
            else {
                return Err(status(
                    Code::DeadlineExceeded,
                    reason::CONNECTOR,
                    "an abandoned write still holds the destination; Destination::teardown was not called",
                ));
            };
            match tokio::time::timeout(
                self.opts.teardown_timeout,
                contain(&self.poison, "Destination::teardown", d.teardown()),
            )
            .await
            {
                Ok(r) => r?.map_err(|e| connector_status(reason::CONNECTOR, &e))?,
                Err(_) => {
                    return Err(status(
                        Code::DeadlineExceeded,
                        reason::CONNECTOR,
                        format!(
                            "Destination::teardown did not return within {:?}",
                            self.opts.teardown_timeout
                        ),
                    ));
                }
            }
        }
        Ok(Response::new(teardown::Response {}))
    }

    async fn lifecycle_on_created(
        &self,
        _: Request<lifecycle::on_created::Request>,
    ) -> Result<Response<lifecycle::on_created::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        let State::Configured(dest) = &mut *st else {
            return Err(wrong_state("LifecycleOnCreated", st.name()));
        };
        contain(&self.poison, "Destination::on_created", dest.on_created())
            .await?
            .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        Ok(Response::new(lifecycle::on_created::Response {}))
    }

    async fn lifecycle_on_updated(
        &self,
        req: Request<lifecycle::on_updated::Request>,
    ) -> Result<Response<lifecycle::on_updated::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        let State::Configured(dest) = &mut *st else {
            return Err(wrong_state("LifecycleOnUpdated", st.name()));
        };
        let before = req.into_inner().config_before;
        contain(
            &self.poison,
            "Destination::on_updated",
            dest.on_updated(&before),
        )
        .await?
        .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        Ok(Response::new(lifecycle::on_updated::Response {}))
    }

    async fn lifecycle_on_deleted(
        &self,
        req: Request<lifecycle::on_deleted::Request>,
    ) -> Result<Response<lifecycle::on_deleted::Response>, Status> {
        self.poison.check()?;
        contain(
            &self.poison,
            "Destination::on_deleted",
            D::on_deleted(req.into_inner().config),
        )
        .await?
        .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        Ok(Response::new(lifecycle::on_deleted::Response {}))
    }
}

fn start_run<D: Destination>(
    dest: Arc<Mutex<D>>,
    inbound: impl Stream<Item = Result<run::Request, Status>> + Send + Unpin + 'static,
    tx: RunTx,
    poison: Poison,
    cancel: CancellationToken,
) -> Running {
    let gate = Arc::new(AckGate::default());
    let (done_tx, done) = watch::channel(None);
    let task = tokio::spawn(write_loop(
        dest,
        inbound,
        tx,
        gate.clone(),
        done_tx,
        poison,
        cancel.clone(),
    ));
    Running {
        gate,
        cancel,
        task,
        done,
    }
}

/// One writer: requests in receive order, acknowledgments in the same order.
async fn write_loop<D: Destination>(
    dest: Arc<Mutex<D>>,
    mut inbound: impl Stream<Item = Result<run::Request, Status>> + Send + Unpin,
    tx: RunTx,
    gate: Arc<AckGate>,
    done: watch::Sender<Option<Vec<u8>>>,
    poison: Poison,
    cancel: CancellationToken,
) {
    // Ends the stream with an error. It is not an acknowledgment, so it may
    // follow Teardown. It waits for a free slot (behind acks Conduit has not
    // read yet) until Teardown or shutdown cancels the run.
    let fail = |st: Status| {
        let tx = tx.clone();
        let cancel = cancel.clone();
        async move {
            tracing::error!(error = %st.message(), "ending the Run stream");
            tokio::select! {
                () = cancel.cancelled() => {},
                _ = tx.send(Err(st)) => {},
            }
        }
    };
    loop {
        let msg = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            m = inbound.next() => m,
        };
        let req = match msg {
            None => {
                tracing::debug!("Conduit closed the record stream");
                break;
            }
            Some(Err(e)) => {
                tracing::info!(error = %e.message(), "record stream ended with an error");
                break;
            }
            Some(Ok(req)) => req,
        };
        if req.records.is_empty() {
            continue;
        }
        let positions: Vec<Vec<u8>> = req.records.iter().map(|r| r.position.clone()).collect();
        let records = match req
            .records
            .into_iter()
            .map(Record::from_proto)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(r) => r,
            Err(e) => {
                // Invariant 6: never write a record that could not be decoded
                // exactly. The batch stays unacknowledged; Conduit stops the
                // pipeline and redelivers it after a restart.
                fail(status(Code::InvalidArgument, reason::RECORD_INVALID, e)).await;
                break;
            }
        };

        let result = {
            let mut d = dest.lock().await;
            contain(&poison, "Destination::write", d.write(&records)).await
        };
        let acks = match result {
            Ok(Ok(())) => acks(&positions, positions.len(), ""),
            Ok(Err(BatchError { written, error })) if written <= positions.len() => {
                tracing::warn!(
                    written,
                    failed = positions.len() - written,
                    error = %error,
                    "write failed; acknowledging the written records and nacking the rest"
                );
                let mut msg = error.full_message();
                if msg.is_empty() {
                    // An empty error string on the wire means "written".
                    msg = "write failed (the connector gave no message)".to_string();
                }
                acks(&positions, written, &msg)
            }
            Ok(Err(BatchError { written, .. })) => {
                // A count beyond the batch cannot be trusted for any record:
                // acknowledge none of them.
                fail(status(
                    Code::Internal,
                    reason::DESTINATION_BATCH_ERROR_INVALID,
                    format!(
                        "write reported {written} records written in a batch of {}",
                        positions.len()
                    ),
                ))
                .await;
                break;
            }
            Err(panic_status) => {
                fail(panic_status).await;
                break;
            }
        };

        let permit = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            p = tx.reserve() => match p {
                Ok(p) => p,
                Err(_) => break,
            },
        };
        // Invariant 1: these acks follow a returned write; the gate refuses
        // them once Teardown has begun.
        if !gate.send(permit, acks) {
            break;
        }
        let _ = done.send(positions.last().cloned());
    }
}

/// The first `written` positions acknowledged as written, the rest with
/// `error`. One acknowledgment per record, in batch order.
fn acks(positions: &[Vec<u8>], written: usize, error: &str) -> run::Response {
    run::Response {
        acks: positions
            .iter()
            .enumerate()
            .map(|(i, p)| run::response::Ack {
                position: p.clone(),
                error: if i < written {
                    String::new()
                } else {
                    error.to_string()
                },
            })
            .collect(),
    }
}

/// A destination for binaries that only implement a source.
pub enum NoDestination {}

impl Destination for NoDestination {
    type Config = config::NoConfig;
    const IMPLEMENTED: bool = false;

    fn new(_: Self::Config) -> Result<Self, ConnectorError> {
        Err(ConnectorError::new("this connector has no destination"))
    }

    async fn open(&mut self) -> Result<(), ConnectorError> {
        match *self {}
    }

    async fn write(&mut self, _: &[Record]) -> Result<(), BatchError> {
        match *self {}
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
