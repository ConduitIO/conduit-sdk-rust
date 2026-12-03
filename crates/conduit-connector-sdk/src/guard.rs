//! Panic containment and the options shared by the run loops.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use tonic::{Code, Status};

use crate::error::{reason, status};

/// Timeouts and sizes of the run loops. The defaults match the Go SDK where
/// it has an equivalent.
#[derive(Debug, Clone)]
pub struct Options {
    /// The `max` passed to `SourceReader::read`, and so the most records in
    /// one Run response.
    pub read_batch_size: usize,
    /// How long Stop waits for a `read` already in progress to return before
    /// it cancels (drops) that read. Default: [`DEFAULT_STOP_READ_GRACE`]
    /// (10 seconds).
    ///
    /// A read that returns within the grace has its records sent, and Stop
    /// reports the last of them. A read still running when the grace ends is
    /// dropped at its next `.await`: its records were never sent, so neither
    /// Stop's last position nor any acknowledgment moves past them, and they
    /// are read again after a restart from Conduit's stored position.
    ///
    /// Raise it for a source whose `read` can block longer (a CDC source that
    /// waits for the next change) and is not safe to cancel. Lower it, down
    /// to zero, to make Stop prompt for a source whose `read` is
    /// cancellation-safe. A Teardown that arrives while Stop is waiting waits
    /// for Stop, so the grace also bounds how long Teardown can be delayed.
    ///
    /// At most [`MAX_STOP_READ_GRACE`] (5 minutes). A larger value is refused,
    /// not clamped: `serve*` exits at start with `plugin.options.invalid`
    /// (see [`Options::validate`]), because Conduit's Stop has no deadline of
    /// its own and an unbounded grace with a `read` that never returns would
    /// make the pipeline impossible to stop.
    /// A `read` that removes data upstream before
    /// returning it (pop-and-forget) loses the records of a cancelled read;
    /// such a source already loses records on any crash and is not supported.
    pub stop_read_grace: Duration,
    /// How long a destination's Stop waits for the last record to be written.
    pub stop_timeout: Duration,
    /// How long Teardown waits for a `read`, `ack` or `write` in progress.
    /// A destination `write` still running after it is abandoned and its
    /// records stay unacknowledged.
    pub teardown_timeout: Duration,
    /// First delay after `read` returns no records or `backoff_retry`.
    pub backoff_min: Duration,
    /// Longest delay between such reads.
    pub backoff_max: Duration,
}

/// The default [`Options::stop_read_grace`].
pub const DEFAULT_STOP_READ_GRACE: Duration = Duration::from_secs(10);

/// The largest [`Options::stop_read_grace`] the SDK accepts.
pub const MAX_STOP_READ_GRACE: Duration = Duration::from_secs(5 * 60);

/// `Options` the SDK refuses. The message names the field, the value and the
/// limit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{}: Options::{field} is {value:?}, above the limit of {limit:?}; use a value up to {limit:?}",
    crate::error::reason::OPTIONS_INVALID
)]
pub struct OptionsError {
    /// The field, for example `stop_read_grace`.
    pub field: &'static str,
    /// The value that was passed.
    pub value: Duration,
    /// The largest value accepted.
    pub limit: Duration,
}

impl Options {
    /// Checks the options. `serve*` calls it before anything else and exits
    /// with the error on stderr if it fails.
    pub fn validate(&self) -> Result<(), OptionsError> {
        // guard: stop-read-grace-ceiling tests=stop_read_grace_above_the_ceiling_is_refused
        // Invariant 7: Stop, and the Teardown queued behind it, must end in a
        // bounded time; Conduit puts no deadline on Stop.
        if self.stop_read_grace > MAX_STOP_READ_GRACE {
            return Err(OptionsError {
                field: "stop_read_grace",
                value: self.stop_read_grace,
                limit: MAX_STOP_READ_GRACE,
            });
        }
        Ok(())
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            read_batch_size: 100,
            stop_read_grace: DEFAULT_STOP_READ_GRACE,
            stop_timeout: Duration::from_secs(60),
            teardown_timeout: Duration::from_secs(60),
            backoff_min: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
        }
    }
}

/// Set once connector code has panicked. From then on every call is refused:
/// the connector's state is unknown, so the engine must restart the plugin and
/// replay from its stored position rather than keep using it.
#[derive(Clone, Default)]
pub(crate) struct Poison(Arc<AtomicBool>);

impl Poison {
    pub(crate) fn check(&self) -> Result<(), Status> {
        if self.0.load(Ordering::SeqCst) {
            return Err(status(
                Code::FailedPrecondition,
                reason::PANIC,
                "connector code panicked earlier; the plugin refuses further calls and must be restarted",
            ));
        }
        Ok(())
    }

    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Runs connector code, turning a panic into a `plugin.panic` status and
/// poisoning the plugin.
pub(crate) async fn contain<T>(
    poison: &Poison,
    what: &str,
    fut: impl Future<Output = T>,
) -> Result<T, Status> {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(v) => Ok(v),
        Err(panic) => {
            poison.set();
            let msg = panic
                .downcast_ref::<&str>()
                .map(|s| (*s).to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "non-string panic payload".to_string());
            tracing::error!(call = what, panic = %msg, "connector code panicked");
            Err(status(
                Code::Internal,
                reason::PANIC,
                format!("connector code panicked in {what}: {msg}"),
            ))
        }
    }
}

/// Exponential backoff for empty reads and `backoff_retry`, as in the Go SDK
/// (factor 2, 100ms to 5s by default).
pub(crate) struct Backoff {
    min: Duration,
    max: Duration,
    next: Duration,
}

impl Backoff {
    pub(crate) fn new(min: Duration, max: Duration) -> Self {
        Self {
            min,
            max,
            next: min,
        }
    }

    pub(crate) fn next_delay(&mut self) -> Duration {
        let d = self.next;
        self.next = (self.next * 2).min(self.max);
        d
    }

    pub(crate) fn reset(&mut self) {
        self.next = self.min;
    }
}
