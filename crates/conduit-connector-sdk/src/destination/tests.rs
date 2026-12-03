//! Run-loop tests for the destination adapter, driving `start_run` with an
//! in-memory record stream.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use conduit_opencdc::{Data, Record};
use conduit_protocol::connector::v3::destination::run;
use proptest::prelude::*;
use tokio::sync::{Notify, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::*;

/// What `write` does for each batch, in order.
#[derive(Clone)]
enum Outcome {
    Ok,
    /// Fail with this many written.
    Partial(usize),
    EmptyMessage(usize),
    Panic,
    /// Wait for the notify, then succeed.
    Block(Arc<Notify>),
}

struct TestDest {
    outcomes: VecDeque<Outcome>,
    written: Arc<StdMutex<Vec<Vec<u8>>>>,
    calls: Arc<StdMutex<usize>>,
}

impl Destination for TestDest {
    type Config = crate::config::NoConfig;
    fn new(_: Self::Config) -> Result<Self, ConnectorError> {
        unreachable!()
    }
    async fn open(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }
    async fn write(&mut self, records: &[Record]) -> Result<(), BatchError> {
        *self.calls.lock().unwrap() += 1;
        let outcome = self.outcomes.pop_front().unwrap_or(Outcome::Ok);
        let n = match outcome.clone() {
            Outcome::Ok => records.len(),
            Outcome::Partial(n) | Outcome::EmptyMessage(n) => n.min(records.len()),
            Outcome::Panic => panic!("writer bug"),
            Outcome::Block(notify) => {
                notify.notified().await;
                records.len()
            }
        };
        self.written
            .lock()
            .unwrap()
            .extend(records[..n].iter().map(|r| r.position.as_bytes().to_vec()));
        match outcome {
            Outcome::Partial(w) => Err(BatchError {
                written: w,
                error: ConnectorError::new("target refused"),
            }),
            Outcome::EmptyMessage(w) => Err(BatchError {
                written: w,
                error: ConnectorError::new(""),
            }),
            _ => Ok(()),
        }
    }
}

struct Harness {
    running: Running,
    rx: mpsc::Receiver<Result<run::Response, Status>>,
    tx: mpsc::UnboundedSender<Result<run::Request, Status>>,
    written: Arc<StdMutex<Vec<Vec<u8>>>>,
    calls: Arc<StdMutex<usize>>,
    poison: Poison,
}

fn start(outcomes: Vec<Outcome>) -> Harness {
    let written = Arc::new(StdMutex::new(Vec::new()));
    let calls = Arc::new(StdMutex::new(0));
    let dest = TestDest {
        outcomes: outcomes.into(),
        written: written.clone(),
        calls: calls.clone(),
    };
    let (tx_out, rx) = mpsc::channel(1);
    let (tx, rx_in) = mpsc::unbounded_channel();
    let poison = Poison::default();
    let running = start_run(
        Arc::new(Mutex::new(dest)),
        UnboundedReceiverStream::new(rx_in),
        tx_out,
        poison.clone(),
        CancellationToken::new(),
    );
    Harness {
        running,
        rx,
        tx,
        written,
        calls,
        poison,
    }
}

fn batch(from: usize, n: usize) -> Vec<conduit_protocol::opencdc::v2::Record> {
    (from..from + n)
        .map(|i| Record::create(format!("p{i}"), None, Data::Raw(vec![])).into_proto())
        .collect()
}

impl Harness {
    fn send(&self, records: Vec<conduit_protocol::opencdc::v2::Record>) {
        self.tx.send(Ok(run::Request { records })).unwrap();
    }

    /// Receives until `n` acks or the stream ends; returns (position, error)
    /// pairs and the final error status, if any.
    async fn acks(&mut self, n: usize) -> (Vec<(String, String)>, Option<Status>) {
        let mut out = Vec::new();
        while out.len() < n {
            match tokio::time::timeout(Duration::from_secs(5), self.rx.recv()).await {
                Ok(Some(Ok(resp))) => out.extend(
                    resp.acks
                        .into_iter()
                        .map(|a| (String::from_utf8(a.position).unwrap(), a.error)),
                ),
                Ok(Some(Err(st))) => return (out, Some(st)),
                Ok(None) => return (out, None),
                Err(_) => panic!("timed out with {} of {n} acks", out.len()),
            }
        }
        (out, None)
    }
}

#[tokio::test]
async fn acks_follow_writes_in_receive_order() {
    let mut h = start(vec![]);
    h.send(batch(0, 2));
    h.send(batch(2, 3));
    let (acks, err) = h.acks(5).await;
    assert!(err.is_none());
    let want: Vec<(String, String)> = (0..5).map(|i| (format!("p{i}"), String::new())).collect();
    assert_eq!(acks, want);
}

#[tokio::test]
async fn partial_batch_acks_the_written_prefix_and_nacks_the_rest() {
    let mut h = start(vec![Outcome::Partial(2)]);
    h.send(batch(0, 4));
    let (acks, _) = h.acks(4).await;
    assert_eq!(acks[0], ("p0".into(), String::new()));
    assert_eq!(acks[1], ("p1".into(), String::new()));
    assert!(acks[2].1.contains("target refused"));
    assert!(acks[3].1.contains("target refused"));
    // The stream stays open: the next batch is written and acked.
    h.send(batch(4, 1));
    let (acks, _) = h.acks(1).await;
    assert_eq!(acks, [("p4".to_string(), String::new())]);
}

#[tokio::test]
async fn a_failure_with_an_empty_message_is_still_a_nack() {
    // An empty error string on the wire means "written"; it must never be sent
    // for a record that was not.
    let mut h = start(vec![Outcome::EmptyMessage(0)]);
    h.send(batch(0, 2));
    let (acks, _) = h.acks(2).await;
    assert!(acks.iter().all(|(_, e)| !e.is_empty()), "{acks:?}");
}

#[tokio::test]
async fn a_written_count_beyond_the_batch_acks_nothing() {
    let mut h = start(vec![Outcome::Partial(9)]);
    h.send(batch(0, 2));
    let (acks, err) = h.acks(2).await;
    assert!(acks.is_empty());
    assert!(
        err.unwrap()
            .message()
            .starts_with(reason::DESTINATION_BATCH_ERROR_INVALID)
    );
}

#[tokio::test]
async fn write_panic_acks_nothing_and_poisons() {
    let mut h = start(vec![Outcome::Panic]);
    h.send(batch(0, 2));
    let (acks, err) = h.acks(2).await;
    assert!(acks.is_empty());
    assert!(err.unwrap().message().starts_with(reason::PANIC));
    assert!(h.poison.check().is_err());
}

#[tokio::test]
async fn a_record_that_cannot_be_decoded_is_never_written() {
    let mut h = start(vec![]);
    let mut recs = batch(0, 2);
    recs[1].operation = 0; // OPERATION_UNSPECIFIED
    h.send(recs);
    let (acks, err) = h.acks(2).await;
    assert!(acks.is_empty());
    assert!(err.unwrap().message().starts_with(reason::RECORD_INVALID));
    assert_eq!(*h.calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn no_ack_after_teardown_begins() {
    let notify = Arc::new(Notify::new());
    let mut h = start(vec![Outcome::Block(notify.clone())]);
    h.send(batch(0, 3));
    // Wait until the write is in progress.
    for _ in 0..500 {
        if *h.calls.lock().unwrap() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Teardown begins: the gate closes before the write returns.
    h.running.gate.close();
    notify.notify_one();
    tokio::time::timeout(Duration::from_secs(5), &mut h.running.task)
        .await
        .unwrap()
        .unwrap();
    // The write finished, yet no ack went out.
    assert_eq!(h.written.lock().unwrap().len(), 3);
    assert!(
        h.rx.try_recv().is_err(),
        "an ack was sent after Teardown began"
    );
}

#[tokio::test]
async fn stop_position_is_reported_once_written() {
    let mut h = start(vec![]);
    h.send(batch(0, 3));
    let (_, _) = h.acks(3).await;
    let mut done = h.running.done.clone();
    tokio::time::timeout(
        Duration::from_secs(1),
        done.wait_for(|p| p.as_deref() == Some(&b"p2"[..])),
    )
    .await
    .unwrap()
    .unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// For random batch sizes and failure points, the acks form a prefix of
    /// the received records, each record gets at most one ack, and a record
    /// is acked as written only if `write` reported it written.
    #[test]
    fn acks_form_a_prefix_with_one_ack_per_record(
        plan in proptest::collection::vec((1usize..6, proptest::option::of(0usize..6)), 1..12)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let outcomes: Vec<Outcome> = plan
                .iter()
                .map(|(n, fail)| match fail {
                    Some(w) => Outcome::Partial((*w).min(*n)),
                    None => Outcome::Ok,
                })
                .collect();
            let mut h = start(outcomes);
            let mut sent = Vec::new();
            let mut expect_ok = Vec::new();
            for (n, fail) in &plan {
                let b = batch(sent.len(), *n);
                let written = fail.map_or(*n, |w| w.min(*n));
                for (i, r) in b.iter().enumerate() {
                    sent.push(String::from_utf8(r.position.clone()).unwrap());
                    expect_ok.push(i < written);
                }
                h.send(b);
            }
            let (acks, err) = h.acks(sent.len()).await;
            prop_assert!(err.is_none());
            prop_assert_eq!(acks.len(), sent.len());
            for (i, (pos, e)) in acks.iter().enumerate() {
                prop_assert_eq!(pos, &sent[i]);
                prop_assert_eq!(e.is_empty(), expect_ok[i], "record {} ack {:?}", i, e);
            }
            // Every record acked as written was in fact written.
            let written: Vec<String> = h.written.lock().unwrap().iter()
                .map(|p| String::from_utf8(p.clone()).unwrap()).collect();
            let acked_ok: Vec<String> = acks.iter().filter(|(_, e)| e.is_empty()).map(|(p, _)| p.clone()).collect();
            prop_assert_eq!(written, acked_ok);
            Ok(())
        })?;
    }
}
