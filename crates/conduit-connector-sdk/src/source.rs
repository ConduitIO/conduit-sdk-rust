//! Source connectors: the traits a connector implements and the protocol
//! adapter that drives them.
//!
//! # Ack and position semantics
//!
//! - A record is *sent* once the SDK has put it on the Run stream. The SDK
//!   tracks the position of every record it sent and not yet saw
//!   acknowledged.
//! - Conduit acknowledges positions in the order the records were sent, and
//!   only after it stored the position durably (`pkg/connector/source.go`
//!   releases acks to the plugin from `onPersistFlushed`). The SDK calls
//!   [`SourceAcker::ack`] once per position, in that order, and only with a
//!   position that is the next one it sent. Any other acknowledgment ends the
//!   stream with `plugin.source.ack_unexpected_position`; the SDK never
//!   invents or skips a position (invariants 1 and 2).
//! - [`Source::open`] receives the position Conduit stored last. The
//!   connector resumes right after it, never from an offset it committed
//!   upstream itself, which may lag behind (invariant 2), and records between
//!   the two are read again (invariant 3: at-least-once).
//! - Stop stops calling `read`, sends what was already read, and returns the
//!   position of the last record actually sent, or an empty position if none
//!   was (invariant 3).

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};

use conduit_opencdc::{Position, Record};
use conduit_protocol::connector::v3::source::{configure, lifecycle, open, run, stop, teardown};
use conduit_protocol::connector::v3::source_plugin_server::SourcePlugin;
use futures_util::{Stream, StreamExt};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::config::{self, Config, ConfigMap};
use crate::error::{ConnectorError, connector_status, reason, status};
use crate::guard::{Backoff, Options, Poison, contain};

/// A source connector: reads records from a system and resumes from a
/// position after a restart.
pub trait Source: Sized + Send + 'static {
    /// The configuration, usually `#[derive(Config)]`.
    type Config: Config;
    /// Reads records; see [`SourceReader`].
    type Reader: SourceReader;
    /// Receives acknowledgments; see [`SourceAcker`].
    type Acker: SourceAcker;

    /// Whether the binary serves a source. Only [`NoSource`] sets it to false.
    #[doc(hidden)]
    const IMPLEMENTED: bool = true;

    /// Creates the source from a validated configuration. Return
    /// [`ConnectorError::invalid_config`] to refuse a configuration the
    /// parameter validations cannot express. Do not connect yet; that is
    /// `open`'s job.
    fn new(config: Self::Config) -> Result<Self, ConnectorError>;

    /// Connects and returns the two halves that read and acknowledge.
    ///
    /// `position` is the position of the last record Conduit durably
    /// processed, or `None` on the first run. Resume right after it, never
    /// from an offset the connector committed upstream: that offset may lag
    /// behind Conduit's (an `ack` that failed), and resuming from it would
    /// only re-read records, while resuming past Conduit's position would skip
    /// them.
    ///
    /// The halves run concurrently, so a `read` that waits for data does not
    /// hold back acknowledgments.
    fn open(
        self,
        position: Option<Position>,
    ) -> impl Future<Output = Result<(Self::Reader, Self::Acker), ConnectorError>> + Send;

    /// Called after `new` and before `open`, the first time the connector runs
    /// in a pipeline. Create what the connector owns (a replication slot).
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
    /// call before it. `config` is the last raw configuration it ran with.
    /// Clean up what `on_created` made.
    fn on_deleted(config: ConfigMap) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        let _ = config;
        async { Ok(()) }
    }
}

/// The reading half of an open source.
pub trait SourceReader: Sized + Send + 'static {
    /// Returns up to `max` records, in the order they must be acknowledged.
    ///
    /// Return an empty `Vec` or [`ConnectorError::backoff_retry`] when nothing
    /// is available; the SDK waits (100ms, doubling up to 5s) and calls again.
    /// Prefer returning soon over blocking for long: Stop waits for a read in
    /// progress only for [`Options::stop_read_grace`] (10 seconds by default;
    /// set it with [`serve_source_with`](crate::serve_source_with)) and then
    /// cancels it.
    ///
    /// Any other error ends the Run stream with `plugin.source.read` after the
    /// records already sent; Conduit restarts the pipeline from its stored
    /// position.
    fn read(
        &mut self,
        max: usize,
    ) -> impl Future<Output = Result<Vec<Record>, ConnectorError>> + Send;

    /// Releases resources. Called once, after reading has stopped.
    fn teardown(self) -> impl Future<Output = Result<(), ConnectorError>> + Send {
        async { Ok(()) }
    }
}

/// The acknowledging half of an open source.
pub trait SourceAcker: Sized + Send + 'static {
    /// Called once per position, in the order the records were read, only
    /// after Conduit stored the position durably.
    ///
    /// Keep it cheap: record the position and commit it upstream
    /// asynchronously, in order. Conduit throttles the pipeline to the rate of
    /// acknowledgments. An error ends the Run stream with `plugin.source.ack`;
    /// no record is lost, because Conduit already stored the position, and the
    /// next `open` resumes from Conduit's position, not the upstream one.
    fn ack(
        &mut self,
        position: Position,
    ) -> impl Future<Output = Result<(), ConnectorError>> + Send;
}

/// The positions sent and not yet acknowledged, oldest first.
#[derive(Default)]
struct SentLog(StdMutex<VecDeque<Vec<u8>>>);

impl SentLog {
    fn push(&self, positions: impl IntoIterator<Item = Vec<u8>>) {
        self.lock().extend(positions);
    }

    fn pop_front(&self) -> Option<Vec<u8>> {
        self.lock().pop_front()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Vec<u8>>> {
        // A panic while holding this lock cannot leave the queue half
        // updated (push and pop are single calls), so poisoning is ignored.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

type RunTx = mpsc::Sender<Result<run::Response, Status>>;

/// Why the read loop ended.
enum ReadEnd {
    /// Stop was requested, or the stream was cancelled.
    Stopped,
    /// Conduit went away (the response stream was dropped).
    StreamClosed,
    /// `read` failed; the error was sent on the stream.
    Failed,
    /// `read` panicked; the reader is gone.
    Panicked,
}

struct ReaderExit<R> {
    reader: Option<R>,
    end: ReadEnd,
}

/// The tasks of one Run stream.
struct Running<S: Source> {
    /// Stop: finish the read in progress, send it, call read no more.
    stop: CancellationToken,
    /// Abandon the read in progress (stop grace expired, Teardown, shutdown,
    /// or the ack side ended).
    read_cancel: CancellationToken,
    /// Stop acknowledging (shutdown, or Teardown's wait expired).
    ack_cancel: CancellationToken,
    reader: Option<JoinHandle<ReaderExit<S::Reader>>>,
    acker: JoinHandle<()>,
    last_sent: Arc<StdMutex<Option<Vec<u8>>>>,
    /// Set once the read loop has ended: the reader it returned, if any.
    stopped_reader: Option<S::Reader>,
}

impl<S: Source> Running<S> {
    fn last_sent(&self) -> Option<Vec<u8>> {
        self.last_sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

enum State<S: Source> {
    New,
    Configured(S),
    Opened(S::Reader, S::Acker),
    /// Run was called. Stays here after Stop, until Teardown, so that the ack
    /// side keeps draining what Conduit still sends.
    Running(Running<S>),
    TornDown,
}

impl<S: Source> State<S> {
    fn name(&self) -> &'static str {
        match self {
            State::New => "new",
            State::Configured(_) => "configured",
            State::Opened(..) => "opened",
            State::Running(_) => "running",
            State::TornDown => "torn down",
        }
    }
}

/// The gRPC `SourcePlugin` service for `S`.
pub(crate) struct SourceService<S: Source> {
    state: Arc<Mutex<State<S>>>,
    poison: Poison,
    opts: Options,
    shutdown: CancellationToken,
}

impl<S: Source> SourceService<S> {
    pub(crate) fn new(opts: Options, poison: Poison, shutdown: CancellationToken) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::New)),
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
impl<S: Source> SourcePlugin for SourceService<S> {
    async fn configure(
        &self,
        req: Request<configure::Request>,
    ) -> Result<Response<configure::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        if !matches!(*st, State::New | State::Configured(_)) {
            return Err(wrong_state("Configure", st.name()));
        }
        let cfg = config::parse::<S::Config>(&req.into_inner().config)
            .map_err(|e| crate::error::config_status(&e))?;
        let src = contain(&self.poison, "Source::new", async { S::new(cfg) })
            .await?
            .map_err(|e| connector_status(reason::CONFIG_INVALID, &e))?;
        *st = State::Configured(src);
        Ok(Response::new(configure::Response {}))
    }

    async fn open(&self, req: Request<open::Request>) -> Result<Response<open::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        // Check before taking the state out, so a call in the wrong state
        // leaves it untouched.
        if !matches!(*st, State::Configured(_)) {
            return Err(wrong_state("Open", st.name()));
        }
        let State::Configured(src) = std::mem::replace(&mut *st, State::New) else {
            return Err(wrong_state("Open", "unknown"));
        };
        let position = req.into_inner().position;
        let position = (!position.is_empty()).then(|| Position::new(position));
        tracing::info!(
            protocol = 3,
            sdk_version = env!("CARGO_PKG_VERSION"),
            resume = position.is_some(),
            "opening source"
        );
        let (reader, acker) = contain(&self.poison, "Source::open", src.open(position))
            .await?
            .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        *st = State::Opened(reader, acker);
        Ok(Response::new(open::Response {}))
    }

    type RunStream = Pin<Box<dyn Stream<Item = Result<run::Response, Status>> + Send + 'static>>;

    async fn run(
        &self,
        req: Request<Streaming<run::Request>>,
    ) -> Result<Response<Self::RunStream>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        if !matches!(*st, State::Opened(..)) {
            return Err(wrong_state("Run", st.name()));
        }
        let State::Opened(reader, acker) = std::mem::replace(&mut *st, State::New) else {
            return Err(wrong_state("Run", "unknown"));
        };
        let (tx, rx) = mpsc::channel(1);
        let running = start_run::<S>(
            reader,
            acker,
            req.into_inner(),
            tx,
            self.opts.clone(),
            self.poison.clone(),
            &self.shutdown,
        );
        *st = State::Running(running);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn stop(&self, _: Request<stop::Request>) -> Result<Response<stop::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        let last = match &mut *st {
            State::Running(r) => {
                stop_reading::<S>(r, &self.opts).await;
                r.last_sent()
            }
            // Run never started: nothing was sent.
            State::Opened(..) => None,
            other => return Err(wrong_state("Stop", other.name())),
        };
        tracing::info!(sent_any = last.is_some(), "source stopped");
        Ok(Response::new(stop::Response {
            last_position: last.unwrap_or_default(),
        }))
    }

    async fn teardown(
        &self,
        _: Request<teardown::Request>,
    ) -> Result<Response<teardown::Response>, Status> {
        self.poison.check()?;
        let mut st = self.state.lock().await;
        let reader = match std::mem::replace(&mut *st, State::TornDown) {
            State::Running(mut r) => {
                // Teardown means no further calls: abandon a read in progress.
                r.read_cancel.cancel();
                stop_reading::<S>(&mut r, &self.opts).await;
                // Conduit closed the stream before Teardown; let the ack side
                // finish the acknowledgments it already received, so the
                // connector's upstream commit is as fresh as Conduit's position.
                if tokio::time::timeout(self.opts.teardown_timeout, &mut r.acker)
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        "ack side did not finish within the teardown timeout; abandoning it"
                    );
                    r.ack_cancel.cancel();
                    r.acker.abort();
                }
                r.stopped_reader.take()
            }
            State::Opened(reader, _) => Some(reader),
            State::New | State::Configured(_) | State::TornDown => None,
        };
        if let Some(reader) = reader {
            match tokio::time::timeout(
                self.opts.teardown_timeout,
                contain(&self.poison, "SourceReader::teardown", reader.teardown()),
            )
            .await
            {
                Ok(r) => r?.map_err(|e| connector_status(reason::CONNECTOR, &e))?,
                Err(_) => {
                    return Err(status(
                        Code::DeadlineExceeded,
                        reason::CONNECTOR,
                        format!(
                            "SourceReader::teardown did not return within {:?}",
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
        let State::Configured(src) = &mut *st else {
            return Err(wrong_state("LifecycleOnCreated", st.name()));
        };
        contain(&self.poison, "Source::on_created", src.on_created())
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
        let State::Configured(src) = &mut *st else {
            return Err(wrong_state("LifecycleOnUpdated", st.name()));
        };
        let before = req.into_inner().config_before;
        contain(&self.poison, "Source::on_updated", src.on_updated(&before))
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
            "Source::on_deleted",
            S::on_deleted(req.into_inner().config),
        )
        .await?
        .map_err(|e| connector_status(reason::CONNECTOR, &e))?;
        Ok(Response::new(lifecycle::on_deleted::Response {}))
    }
}

/// Starts the read and ack tasks of one Run stream.
fn start_run<S: Source>(
    reader: S::Reader,
    acker: S::Acker,
    inbound: impl Stream<Item = Result<run::Request, Status>> + Send + Unpin + 'static,
    tx: RunTx,
    opts: Options,
    poison: Poison,
    shutdown: &CancellationToken,
) -> Running<S> {
    let stop = CancellationToken::new();
    let read_cancel = shutdown.child_token();
    let ack_cancel = shutdown.child_token();
    let sent = Arc::new(SentLog::default());
    let last_sent = Arc::new(StdMutex::new(None));
    let reader = tokio::spawn(read_loop(
        reader,
        tx.clone(),
        sent.clone(),
        last_sent.clone(),
        opts,
        poison.clone(),
        stop.clone(),
        read_cancel.clone(),
    ));
    let acker = tokio::spawn(ack_loop(
        acker,
        inbound,
        tx,
        sent,
        poison,
        ack_cancel.clone(),
        read_cancel.clone(),
    ));
    Running {
        stop,
        read_cancel,
        ack_cancel,
        reader: Some(reader),
        acker,
        last_sent,
        stopped_reader: None,
    }
}

/// Stops the read loop: no new `read` starts; a read in progress gets
/// `stop_read_grace` to return (its records are sent), then it is cancelled.
/// Idempotent. The ack side keeps running.
async fn stop_reading<S: Source>(r: &mut Running<S>, opts: &Options) {
    r.stop.cancel();
    let Some(mut task) = r.reader.take() else {
        return;
    };
    let exit = match tokio::time::timeout(opts.stop_read_grace, &mut task).await {
        Ok(res) => res.ok(),
        Err(_) => {
            tracing::warn!(
                grace = ?opts.stop_read_grace,
                "read did not return within the stop grace; cancelling it (its records were never sent)"
            );
            r.read_cancel.cancel();
            match tokio::time::timeout(opts.teardown_timeout, &mut task).await {
                Ok(res) => res.ok(),
                Err(_) => {
                    task.abort();
                    None
                }
            }
        }
    };
    if let Some(exit) = exit {
        if matches!(exit.end, ReadEnd::Failed | ReadEnd::Panicked) {
            tracing::debug!("read loop had already ended with an error");
        }
        r.stopped_reader = exit.reader;
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_loop<R: SourceReader>(
    mut reader: R,
    tx: RunTx,
    sent: Arc<SentLog>,
    last_sent: Arc<StdMutex<Option<Vec<u8>>>>,
    opts: Options,
    poison: Poison,
    stop: CancellationToken,
    cancel: CancellationToken,
) -> ReaderExit<R> {
    let mut backoff = Backoff::new(opts.backoff_min, opts.backoff_max);
    let end = loop {
        if stop.is_cancelled() || cancel.is_cancelled() {
            break ReadEnd::Stopped;
        }
        // A read in progress is not interrupted by Stop, only by cancel (the
        // stop grace expired, Teardown, or shutdown), so authors do not need
        // cancellation-safe reads for a normal stop.
        let res = tokio::select! {
            biased;
            () = cancel.cancelled() => break ReadEnd::Stopped,
            r = contain(&poison, "SourceReader::read", reader.read(opts.read_batch_size)) => r,
        };
        let records = match res {
            Err(panic_status) => {
                tokio::select! {
                    () = cancel.cancelled() => {},
                    _ = tx.send(Err(panic_status)) => {},
                }
                return ReaderExit {
                    reader: None,
                    end: ReadEnd::Panicked,
                };
            }
            Ok(Ok(records)) => records,
            Ok(Err(e)) if e.is_backoff_retry() => Vec::new(),
            Ok(Err(e)) => {
                tracing::error!(error = %e, "read failed; ending the Run stream after the records already sent");
                // The error goes behind the records already queued, so they
                // still reach Conduit first.
                tokio::select! {
                    () = cancel.cancelled() => {},
                    _ = tx.send(Err(connector_status(reason::SOURCE_READ, &e))) => {},
                }
                break ReadEnd::Failed;
            }
        };
        if records.is_empty() {
            let delay = backoff.next_delay();
            tokio::select! {
                () = stop.cancelled() => {},
                () = cancel.cancelled() => {},
                () = tokio::time::sleep(delay) => {},
            }
            continue;
        }
        backoff.reset();

        // guard: source-position-not-empty tests=a_record_without_a_position_ends_the_stream
        // Invariant 2: a record without a position can be neither resumed
        // after nor told apart from "nothing sent" in Stop's answer, so it is
        // refused instead of sent.
        if records.iter().any(|r| r.position.is_empty()) {
            let st = status(
                Code::InvalidArgument,
                reason::RECORD_INVALID,
                "the source returned a record with an empty position; every record needs a position to resume from",
            );
            tracing::error!("read returned a record with an empty position; ending the Run stream");
            tokio::select! {
                () = cancel.cancelled() => {},
                _ = tx.send(Err(st)) => {},
            }
            break ReadEnd::Failed;
        }

        let positions: Vec<Vec<u8>> = records
            .iter()
            .map(|r| r.position.as_bytes().to_vec())
            .collect();
        let last = positions.last().cloned();
        let msg = run::Response {
            records: records.into_iter().map(Record::into_proto).collect(),
        };
        // The bounded channel is the read buffer: when Conduit does not keep
        // up, this waits and `read` is not called (no unbounded memory).
        let permit = tokio::select! {
            () = cancel.cancelled() => break ReadEnd::Stopped,
            p = tx.reserve() => match p {
                Ok(p) => p,
                Err(_) => break ReadEnd::StreamClosed,
            },
        };
        // Invariant 1/2: the position is logged as sent before the record can
        // reach Conduit, so its acknowledgment always finds it.
        sent.push(positions);
        permit.send(Ok(msg));
        // guard: source-last-sent-after-send tests=stop_never_reports_a_record_blocked_on_a_full_stream
        // Invariant 3: Stop reports this as the last record sent, so it is
        // set only after the records are on the stream. Set earlier, a read
        // waiting behind a full stream and then cancelled would make Stop name
        // a position Conduit never receives.
        *last_sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = last;
    };
    match end {
        ReadEnd::Stopped => tracing::debug!("read loop stopped"),
        ReadEnd::StreamClosed => tracing::info!("read loop ended: Conduit closed the Run stream"),
        ReadEnd::Failed | ReadEnd::Panicked => {}
    }
    ReaderExit {
        reader: Some(reader),
        end,
    }
}

async fn ack_loop<A: SourceAcker>(
    mut acker: A,
    mut inbound: impl Stream<Item = Result<run::Request, Status>> + Send + Unpin,
    tx: RunTx,
    sent: Arc<SentLog>,
    poison: Poison,
    cancel: CancellationToken,
    read_cancel: CancellationToken,
) {
    let fail = |st: Status| {
        let tx = tx.clone();
        let read_cancel = read_cancel.clone();
        let cancel = cancel.clone();
        async move {
            tracing::error!(error = %st.message(), "ending the Run stream");
            // Stop reading first, then queue the error behind the records
            // already sent. The read loop sees the cancel and stops queueing,
            // so the wait for a free slot ends once Conduit takes the queued
            // records or goes away.
            read_cancel.cancel();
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
                tracing::debug!("Conduit closed the ack stream");
                break;
            }
            Some(Err(e)) => {
                tracing::info!(error = %e.message(), "ack stream ended with an error");
                break;
            }
            Some(Ok(req)) => req,
        };
        for pos in req.ack_positions {
            // guard: source-ack-matches-sent tests=ack_of_a_position_never_sent_fails_closed
            // Invariants 1 and 2: pass the connector only the next position
            // it sent. Anything else would let it commit upstream past a record
            // Conduit has not stored, so it fails the stream instead.
            match sent.pop_front() {
                Some(expected) if expected == pos => {}
                other => {
                    let what = if other.is_some() {
                        "is not the next position the source sent"
                    } else {
                        "was acknowledged but no record is waiting for an acknowledgment"
                    };
                    fail(status(
                        Code::FailedPrecondition,
                        reason::SOURCE_ACK_UNEXPECTED,
                        format!(
                            "acknowledged position {what}; refusing to pass it to the connector"
                        ),
                    ))
                    .await;
                    return;
                }
            }
            match contain(&poison, "SourceAcker::ack", acker.ack(Position::new(pos))).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    fail(connector_status(reason::SOURCE_ACK, &e)).await;
                    return;
                }
                Err(panic_status) => {
                    fail(panic_status).await;
                    return;
                }
            }
        }
    }
    // Nobody acknowledges records from here on, so reading more is pointless.
    read_cancel.cancel();
}

/// A source for binaries that only implement a destination. Every call fails
/// with `plugin.unimplemented`.
pub enum NoSource {}

/// The reader and acker of [`NoSource`]; never constructed.
pub enum NoSourceHalf {}

impl Source for NoSource {
    type Config = config::NoConfig;
    type Reader = NoSourceHalf;
    type Acker = NoSourceHalf;
    const IMPLEMENTED: bool = false;

    fn new(_: Self::Config) -> Result<Self, ConnectorError> {
        Err(ConnectorError::new("this connector has no source"))
    }

    async fn open(
        self,
        _: Option<Position>,
    ) -> Result<(NoSourceHalf, NoSourceHalf), ConnectorError> {
        match self {}
    }
}

impl SourceReader for NoSourceHalf {
    async fn read(&mut self, _: usize) -> Result<Vec<Record>, ConnectorError> {
        match *self {}
    }
}

impl SourceAcker for NoSourceHalf {
    async fn ack(&mut self, _: Position) -> Result<(), ConnectorError> {
        match *self {}
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
