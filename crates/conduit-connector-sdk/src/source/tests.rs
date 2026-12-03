//! Run-loop tests for the source adapter. They drive `start_run` with an
//! in-memory ack stream, the same function the gRPC `Run` handler calls.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use conduit_opencdc::{Data, Position, Record};
use conduit_protocol::connector::v3::source::run;
use tokio::sync::{Notify, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::*;

/// What a test reader does on each call.
enum Step {
    Records(Vec<&'static str>),
    Fail,
    Panic,
    /// Block until the notify fires, then return these records.
    Block(Arc<Notify>, Vec<&'static str>),
    /// Block forever.
    Hang,
    /// Return one record with an empty position.
    NoPosition,
}

struct TestReader {
    steps: VecDeque<Step>,
    calls: Arc<StdMutex<usize>>,
}

impl SourceReader for TestReader {
    async fn read(&mut self, _max: usize) -> Result<Vec<Record>, ConnectorError> {
        *self.calls.lock().unwrap() += 1;
        let recs = |ps: Vec<&'static str>| {
            ps.into_iter()
                .map(|p| Record::create(p, None, Data::Raw(p.as_bytes().to_vec())))
                .collect()
        };
        match self.steps.pop_front() {
            None => Err(ConnectorError::backoff_retry()),
            Some(Step::Records(ps)) => Ok(recs(ps)),
            Some(Step::NoPosition) => Ok(vec![Record::create("", None, Data::Raw(vec![]))]),
            Some(Step::Fail) => Err(ConnectorError::new("upstream is gone")),
            Some(Step::Panic) => panic!("reader bug"),
            Some(Step::Block(n, ps)) => {
                n.notified().await;
                Ok(recs(ps))
            }
            Some(Step::Hang) => std::future::pending().await,
        }
    }
}

#[derive(Clone, Default)]
struct TestAcker {
    acked: Arc<StdMutex<Vec<Position>>>,
    fail_at: Option<&'static str>,
}

impl SourceAcker for TestAcker {
    async fn ack(&mut self, position: Position) -> Result<(), ConnectorError> {
        if self
            .fail_at
            .is_some_and(|f| f.as_bytes() == position.as_bytes())
        {
            return Err(ConnectorError::new("upstream commit failed"));
        }
        self.acked.lock().unwrap().push(position);
        Ok(())
    }
}

struct TestSource;

impl Source for TestSource {
    type Config = crate::config::NoConfig;
    type Reader = TestReader;
    type Acker = TestAcker;
    fn new(_: Self::Config) -> Result<Self, ConnectorError> {
        Ok(TestSource)
    }
    async fn open(self, _: Option<Position>) -> Result<(TestReader, TestAcker), ConnectorError> {
        unreachable!("tests build the halves directly")
    }
}

struct Harness {
    running: Running<TestSource>,
    rx: mpsc::Receiver<Result<run::Response, Status>>,
    acks_tx: mpsc::UnboundedSender<Result<run::Request, Status>>,
    acked: Arc<StdMutex<Vec<Position>>>,
    reads: Arc<StdMutex<usize>>,
    poison: Poison,
    opts: Options,
}

fn opts() -> Options {
    Options {
        stop_read_grace: Duration::from_millis(200),
        teardown_timeout: Duration::from_millis(500),
        backoff_min: Duration::from_millis(1),
        backoff_max: Duration::from_millis(5),
        ..Options::default()
    }
}

fn start(steps: Vec<Step>, acker: TestAcker) -> Harness {
    let reads = Arc::new(StdMutex::new(0));
    let reader = TestReader {
        steps: steps.into(),
        calls: reads.clone(),
    };
    let acked = acker.acked.clone();
    let (tx, rx) = mpsc::channel(1);
    let (acks_tx, acks_rx) = mpsc::unbounded_channel();
    let poison = Poison::default();
    let opts = opts();
    let running = start_run::<TestSource>(
        reader,
        acker,
        UnboundedReceiverStream::new(acks_rx),
        tx,
        opts.clone(),
        poison.clone(),
        &CancellationToken::new(),
    );
    Harness {
        running,
        rx,
        acks_tx,
        acked,
        reads,
        poison,
        opts,
    }
}

impl Harness {
    async fn recv_positions(&mut self) -> Vec<String> {
        let msg = tokio::time::timeout(Duration::from_secs(5), self.rx.recv())
            .await
            .expect("a message within 5s")
            .expect("stream open");
        msg.expect("records, not an error")
            .records
            .into_iter()
            .map(|r| String::from_utf8(r.position).unwrap())
            .collect()
    }

    async fn recv_error(&mut self) -> Status {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), self.rx.recv())
                .await
                .expect("a message within 5s")
                .expect("stream open");
            if let Err(st) = msg {
                return st;
            }
        }
    }

    fn ack(&self, positions: &[&str]) {
        self.acks_tx
            .send(Ok(run::Request {
                ack_positions: positions.iter().map(|p| p.as_bytes().to_vec()).collect(),
            }))
            .unwrap();
    }

    async fn wait_acked(&self, n: usize) -> Vec<String> {
        for _ in 0..500 {
            let a = self.acked.lock().unwrap().clone();
            if a.len() >= n {
                return a
                    .iter()
                    .map(|p| String::from_utf8(p.as_bytes().to_vec()).unwrap())
                    .collect();
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("connector did not receive {n} acks");
    }

    fn acked(&self) -> Vec<String> {
        self.acked
            .lock()
            .unwrap()
            .iter()
            .map(|p| String::from_utf8(p.as_bytes().to_vec()).unwrap())
            .collect()
    }
}

#[tokio::test]
async fn records_are_sent_and_acks_reach_the_connector_in_order() {
    let mut h = start(
        vec![Step::Records(vec!["a", "b"]), Step::Records(vec!["c"])],
        TestAcker::default(),
    );
    assert_eq!(h.recv_positions().await, ["a", "b"]);
    assert_eq!(h.recv_positions().await, ["c"]);
    h.ack(&["a", "b"]);
    h.ack(&["c"]);
    assert_eq!(h.wait_acked(3).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn ack_of_a_position_never_sent_fails_closed() {
    let mut h = start(vec![Step::Records(vec!["a", "b"])], TestAcker::default());
    assert_eq!(h.recv_positions().await, ["a", "b"]);
    // "b" is not the next position ("a" is): the connector must never see it.
    h.ack(&["b"]);
    let st = h.recv_error().await;
    assert!(
        st.message().starts_with(reason::SOURCE_ACK_UNEXPECTED),
        "{st:?}"
    );
    assert!(h.acked().is_empty());

    // A position that was never sent at all is refused the same way.
    let mut h = start(vec![Step::Records(vec!["a"])], TestAcker::default());
    assert_eq!(h.recv_positions().await, ["a"]);
    h.ack(&["a", "zzz"]);
    let st = h.recv_error().await;
    assert!(
        st.message().starts_with(reason::SOURCE_ACK_UNEXPECTED),
        "{st:?}"
    );
    assert_eq!(h.acked(), ["a"]);
}

#[tokio::test]
async fn stop_returns_the_last_position_sent() {
    let notify = Arc::new(Notify::new());
    let mut h = start(
        vec![
            Step::Records(vec!["1", "2"]),
            Step::Block(notify.clone(), vec!["3", "4"]),
        ],
        TestAcker::default(),
    );
    assert_eq!(h.recv_positions().await, ["1", "2"]);
    // Stop while a read is in progress: it gets the grace to return, and its
    // records are sent before Stop answers.
    let n = notify.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        n.notify_one();
    });
    let consumer = tokio::spawn(async move {
        let p = h.recv_positions().await;
        (h, p)
    });
    let (mut h, p) = consumer.await.unwrap();
    assert_eq!(p, ["3", "4"]);
    let opts = h.opts.clone();
    stop_reading(&mut h.running, &opts).await;
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"4"[..]));
    // No read starts after Stop.
    let reads = *h.reads.lock().unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(*h.reads.lock().unwrap(), reads);
    // Acks keep flowing after Stop.
    h.ack(&["1", "2", "3", "4"]);
    assert_eq!(h.wait_acked(4).await, ["1", "2", "3", "4"]);
}

#[tokio::test]
async fn stop_with_nothing_sent_returns_no_position() {
    let mut h = start(vec![], TestAcker::default());
    let opts = h.opts.clone();
    stop_reading(&mut h.running, &opts).await;
    assert_eq!(h.running.last_sent(), None);
}

#[tokio::test]
async fn stop_cancels_a_read_that_outlives_the_grace() {
    let mut h = start(
        vec![Step::Records(vec!["1"]), Step::Hang],
        TestAcker::default(),
    );
    assert_eq!(h.recv_positions().await, ["1"]);
    let opts = h.opts.clone();
    let started = std::time::Instant::now();
    stop_reading(&mut h.running, &opts).await;
    assert!(started.elapsed() < Duration::from_secs(2));
    // The hung read's records were never sent, so Stop does not name them.
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"1"[..]));
    // The reader came back (the read future was dropped, not the reader).
    assert!(h.running.stopped_reader.is_some());
}

#[tokio::test]
async fn read_error_ends_the_stream_after_the_records_already_sent() {
    let mut h = start(
        vec![Step::Records(vec!["1", "2"]), Step::Fail],
        TestAcker::default(),
    );
    assert_eq!(h.recv_positions().await, ["1", "2"]);
    let st = h.recv_error().await;
    assert!(st.message().starts_with(reason::SOURCE_READ), "{st:?}");
    // Acks for records Conduit already received are still delivered.
    h.ack(&["1", "2"]);
    assert_eq!(h.wait_acked(2).await, ["1", "2"]);
    // A later Stop names the last record actually sent.
    let opts = h.opts.clone();
    stop_reading(&mut h.running, &opts).await;
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"2"[..]));
}

#[tokio::test]
async fn ack_error_ends_the_stream_and_stops_reading() {
    let acker = TestAcker {
        fail_at: Some("2"),
        ..TestAcker::default()
    };
    let mut h = start(vec![Step::Records(vec!["1", "2", "3"])], acker);
    assert_eq!(h.recv_positions().await, ["1", "2", "3"]);
    h.ack(&["1", "2", "3"]);
    let st = h.recv_error().await;
    assert!(st.message().starts_with(reason::SOURCE_ACK), "{st:?}");
    // Nothing after the failed ack reaches the connector.
    assert_eq!(h.acked(), ["1"]);
    assert!(h.running.read_cancel.is_cancelled());
}

#[tokio::test]
async fn read_panic_becomes_plugin_panic_and_poisons() {
    let mut h = start(vec![Step::Panic], TestAcker::default());
    let st = h.recv_error().await;
    assert!(st.message().starts_with(reason::PANIC), "{st:?}");
    assert!(h.poison.check().is_err());
}

#[tokio::test]
async fn read_is_not_called_while_conduit_does_not_take_records() {
    // Conduit never receives: after the channel (1 message) and one read in
    // hand, the loop must wait instead of reading on.
    let h = start(
        (0..10).map(|_| Step::Records(vec!["x"])).collect(),
        TestAcker::default(),
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        *h.reads.lock().unwrap() <= 2,
        "reads: {}",
        *h.reads.lock().unwrap()
    );
}

#[tokio::test]
async fn ack_stream_end_stops_reading() {
    let mut h = start(vec![Step::Records(vec!["1"])], TestAcker::default());
    assert_eq!(h.recv_positions().await, ["1"]);
    drop(h.acks_tx);
    for _ in 0..500 {
        if h.running.read_cancel.is_cancelled() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("reading did not stop after the ack stream ended");
}

/// A call in the wrong state is refused and leaves the state as it was (an
/// early version replaced the state before checking it, so a second Open or
/// Run dropped the running connector).
#[tokio::test]
async fn a_call_in_the_wrong_state_keeps_the_state() {
    use conduit_protocol::connector::v3::source::open;
    use conduit_protocol::connector::v3::source_plugin_server::SourcePlugin;
    let svc = SourceService::<TestSource>::new(opts(), Poison::default(), CancellationToken::new());
    *svc.state.lock().await = State::Opened(
        TestReader {
            steps: VecDeque::new(),
            calls: Arc::default(),
        },
        TestAcker::default(),
    );
    let err = svc
        .open(tonic::Request::new(open::Request { position: vec![] }))
        .await
        .unwrap_err();
    assert!(err.message().contains("state opened"), "{err:?}");
    assert!(matches!(*svc.state.lock().await, State::Opened(..)));
}

#[tokio::test]
async fn a_record_without_a_position_ends_the_stream() {
    let mut h = start(
        vec![Step::Records(vec!["1"]), Step::NoPosition],
        TestAcker::default(),
    );
    assert_eq!(h.recv_positions().await, ["1"]);
    let st = h.recv_error().await;
    assert!(st.message().starts_with(reason::RECORD_INVALID), "{st:?}");
    let opts = h.opts.clone();
    stop_reading(&mut h.running, &opts).await;
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"1"[..]));
}

#[test]
fn the_default_stop_read_grace_is_ten_seconds() {
    // Documented in the README and on Options::stop_read_grace.
    assert_eq!(Options::default().stop_read_grace, Duration::from_secs(10));
    assert_eq!(
        crate::guard::DEFAULT_STOP_READ_GRACE,
        Duration::from_secs(10)
    );
}

/// The grace is the caller's setting, not a constant: the same slow read is
/// sent under a long grace and cancelled under a short one.
#[tokio::test]
async fn stop_read_grace_is_configurable() {
    for (grace, sent) in [
        (Duration::from_secs(2), true),
        (Duration::from_millis(20), false),
    ] {
        let notify = Arc::new(Notify::new());
        let mut h = start(
            vec![
                Step::Records(vec!["1"]),
                Step::Block(notify.clone(), vec!["2"]),
            ],
            TestAcker::default(),
        );
        h.opts.stop_read_grace = grace;
        assert_eq!(h.recv_positions().await, ["1"]);
        // The read in progress returns after 200ms.
        let n = notify.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            n.notify_one();
        });
        // Conduit keeps taking records while Stop waits.
        let mut rx = std::mem::replace(&mut h.rx, mpsc::channel(1).1);
        let taker = tokio::spawn(async move {
            let mut got = Vec::new();
            while let Ok(Some(Ok(m))) =
                tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            {
                got.extend(
                    m.records
                        .into_iter()
                        .map(|r| String::from_utf8(r.position).unwrap()),
                );
            }
            got
        });
        let opts = h.opts.clone();
        stop_reading(&mut h.running, &opts).await;
        let last = h.running.last_sent();
        let got = taker.await.unwrap();
        if sent {
            assert_eq!(last.as_deref(), Some(&b"2"[..]), "grace {grace:?}");
            assert_eq!(got, ["2"]);
        } else {
            assert_eq!(last.as_deref(), Some(&b"1"[..]), "grace {grace:?}");
            assert!(got.is_empty(), "a cancelled read sent {got:?}");
        }
    }
}

/// Stop names only records that reached the stream. Conduit takes nothing:
/// "1" fills the channel and "2" waits for a slot until the grace ends and the
/// read loop is cancelled. Stop must report "1", never "2". (Written by the
/// review of #2, which found the guard untested.)
#[tokio::test]
async fn stop_never_reports_a_record_blocked_on_a_full_stream() {
    let mut h = start(
        vec![Step::Records(vec!["1"]), Step::Records(vec!["2"])],
        TestAcker::default(),
    );
    h.opts.stop_read_grace = Duration::from_millis(50);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let opts = h.opts.clone();
    stop_reading(&mut h.running, &opts).await;
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"1"[..]));
    assert_eq!(h.recv_positions().await, ["1"]);
}

#[test]
fn stop_read_grace_above_the_ceiling_is_refused() {
    use crate::guard::MAX_STOP_READ_GRACE;
    let at = Options {
        stop_read_grace: MAX_STOP_READ_GRACE,
        ..Options::default()
    };
    assert_eq!(at.validate(), Ok(()));
    let above = Options {
        stop_read_grace: MAX_STOP_READ_GRACE + Duration::from_nanos(1),
        ..Options::default()
    };
    let err = above.validate().unwrap_err();
    assert_eq!(err.field, "stop_read_grace");
    let msg = err.to_string();
    assert!(msg.starts_with(reason::OPTIONS_INVALID), "{msg}");
    assert!(
        msg.contains("stop_read_grace") && msg.contains("300s"),
        "{msg}"
    );
    let max = Options {
        stop_read_grace: Duration::MAX,
        ..Options::default()
    };
    assert!(max.validate().is_err());
}

/// Zero is the documented setting for a cancellation-safe read: it is
/// accepted, and Stop cancels a read in progress at once without sending
/// its records or reporting their position.
#[tokio::test]
async fn zero_stop_read_grace_cancels_a_read_in_progress_at_once() {
    let zero = Options {
        stop_read_grace: Duration::ZERO,
        ..Options::default()
    };
    assert_eq!(zero.validate(), Ok(()));

    let notify = Arc::new(Notify::new());
    let mut h = start(
        vec![
            Step::Records(vec!["1"]),
            Step::Block(notify.clone(), vec!["2"]),
        ],
        TestAcker::default(),
    );
    h.opts.stop_read_grace = Duration::ZERO;
    assert_eq!(h.recv_positions().await, ["1"]);
    // Let the second read start and block.
    for _ in 0..500 {
        if *h.reads.lock().unwrap() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let opts = h.opts.clone();
    let started = std::time::Instant::now();
    stop_reading(&mut h.running, &opts).await;
    assert!(started.elapsed() < Duration::from_secs(1));
    // The read is cancelled; releasing it now changes nothing.
    notify.notify_one();
    assert_eq!(h.running.last_sent().as_deref(), Some(&b"1"[..]));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), h.rx.recv())
            .await
            .map_or(true, |m| m.is_none()),
        "a cancelled read sent records"
    );
}
