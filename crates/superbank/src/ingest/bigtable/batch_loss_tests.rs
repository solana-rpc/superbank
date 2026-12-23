// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Runs the ingest against an in-process BigTable (`ReadRows` only) and
//! ClickHouse, through the real `LedgerStorage` client.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io::Write,
    sync::{Mutex, atomic::AtomicUsize},
};

use axum::{Router, body::Bytes, extract::Request, routing::post};
use futures::{future::BoxFuture, stream};
use prost::Message;
use solana_storage_proto::convert::generated;
use tokio::{net::TcpListener, time::timeout};

use super::*;

const DEADLINE: Duration = Duration::from_secs(20);
/// `CompressionMethod::NoCompression`, the prefix of every stored cell.
const NO_COMPRESSION: [u8; 4] = [0; 4];

// The subset of google.bigtable.v2 that the client uses to read blocks.

#[derive(Clone, PartialEq, Message)]
struct ReadRowsRequest {
    #[prost(message, optional, tag = "2")]
    rows: Option<RowSet>,
    #[prost(int64, tag = "4")]
    rows_limit: i64,
}

#[derive(Clone, PartialEq, Message)]
struct RowSet {
    #[prost(bytes = "vec", repeated, tag = "1")]
    row_keys: Vec<Vec<u8>>,
    #[prost(message, repeated, tag = "2")]
    row_ranges: Vec<RowRange>,
}

#[derive(Clone, PartialEq, Message)]
struct RowRange {
    #[prost(bytes = "vec", tag = "1")]
    start_key_closed: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct ReadRowsResponse {
    #[prost(message, repeated, tag = "1")]
    chunks: Vec<CellChunk>,
}

#[derive(Clone, PartialEq, Message)]
struct CellChunk {
    #[prost(bytes = "vec", tag = "1")]
    row_key: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    qualifier: Option<Vec<u8>>,
    #[prost(bytes = "vec", tag = "6")]
    value: Vec<u8>,
    #[prost(bool, tag = "9")]
    commit_row: bool,
}

#[derive(Clone, Copy)]
enum Cell {
    Block,
    /// The client panics while decoding this cell.
    Panics,
    /// The client drops this block without an error.
    Dropped,
}

fn cell_value(slot: u64, cell: Cell) -> Vec<u8> {
    if matches!(cell, Cell::Panics) {
        return [&NO_COMPRESSION[..], &[0xff; 8]].concat();
    }
    let mut block = generated::ConfirmedBlock {
        previous_blockhash: bs58::encode([0u8; 32]).into_string(),
        blockhash: bs58::encode(blockhash(slot)).into_string(),
        parent_slot: slot - 1,
        ..Default::default()
    };
    if matches!(cell, Cell::Dropped) {
        block.transactions.push(generated::ConfirmedTransaction {
            transaction: None,
            meta: Some(generated::TransactionStatusMeta {
                err: Some(generated::TransactionError { err: vec![0xff; 4] }),
                ..Default::default()
            }),
        });
    }
    [&NO_COMPRESSION[..], &block.encode_to_vec()].concat()
}

/// A marker that can be found in the bytes of a ClickHouse insert.
fn blockhash(slot: u64) -> [u8; 32] {
    let mut hash = [0xab; 32];
    hash[24..].copy_from_slice(&slot.to_be_bytes());
    hash
}

#[derive(Clone)]
struct FakeBigtable {
    cells: Arc<BTreeMap<u64, Cell>>,
    /// A fetch of this slot waits for a permit.
    held_slot: Option<u64>,
    hold: Arc<Semaphore>,
    fetches: Arc<AtomicUsize>,
}

impl FakeBigtable {
    async fn read_rows(self, request: ReadRowsRequest) -> ReadRowsResponse {
        let rows = request.rows.expect("row set");
        let parse = |key: &[u8]| u64::from_str_radix(std::str::from_utf8(key).unwrap(), 16);
        let chunk = |slot: u64, value| CellChunk {
            row_key: format!("{slot:016x}").into_bytes(),
            qualifier: Some(b"proto".to_vec()),
            value,
            commit_row: true,
        };
        if let Some(range) = rows.row_ranges.first() {
            let start = parse(&range.start_key_closed).unwrap();
            let chunks = self
                .cells
                .range(start..)
                .take(request.rows_limit as usize)
                .map(|(slot, _)| chunk(*slot, vec![]))
                .collect();
            return ReadRowsResponse { chunks };
        }

        self.fetches.fetch_add(1, Ordering::Relaxed);
        let slots: Vec<u64> = rows.row_keys.iter().map(|k| parse(k).unwrap()).collect();
        if self.held_slot.is_some_and(|slot| slots.contains(&slot)) {
            self.hold.acquire().await.unwrap().forget();
        }
        let chunks = slots
            .iter()
            .filter_map(|slot| Some(chunk(*slot, cell_value(*slot, *self.cells.get(slot)?))))
            .collect();
        ReadRowsResponse { chunks }
    }
}

impl tonic::server::ServerStreamingService<ReadRowsRequest> for FakeBigtable {
    type Response = ReadRowsResponse;
    type ResponseStream = stream::Iter<std::vec::IntoIter<Result<ReadRowsResponse, tonic::Status>>>;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::ResponseStream>, tonic::Status>>;

    fn call(&mut self, request: tonic::Request<ReadRowsRequest>) -> Self::Future {
        let server = self.clone();
        Box::pin(async move {
            let response = server.read_rows(request.into_inner()).await;
            Ok(tonic::Response::new(stream::iter(vec![Ok(response)])))
        })
    }
}

struct Harness {
    args: Args,
    bigtable: FakeBigtable,
    inserts: Arc<Mutex<Vec<Bytes>>>,
    /// Every ClickHouse insert takes a permit.
    insert_permits: Arc<Semaphore>,
    shutdown_tx: watch::Sender<u64>,
}

impl Harness {
    /// Serves blocks at `slots`, except where `special` says otherwise.
    fn new(slots: impl IntoIterator<Item = u64>, special: &[(u64, Cell)]) -> Self {
        metrics::force_init("bigtable", None);
        let mut args = crate::cli::test_args();
        args.bigtable_discovery_limit = 1_000;
        args.bigtable_fetch_batch_size = 5;
        args.bigtable_fetch_concurrency = 2;
        args.bigtable_decode_concurrency = 2;
        args.bigtable_insert_concurrency = 1;
        args.bigtable_progress_every_slots = 1_000;
        args.transactions_flush_rows = 1_000;
        args.blocks_flush_rows = 1_000;
        args.flush_interval_secs = 1_000;
        args.flush_every_block = false;
        let mut cells: BTreeMap<_, _> = slots.into_iter().map(|s| (s, Cell::Block)).collect();
        cells.extend(special.iter().copied());
        Self {
            args,
            bigtable: FakeBigtable {
                cells: Arc::new(cells),
                held_slot: None,
                hold: Arc::new(Semaphore::new(0)),
                fetches: Arc::default(),
            },
            inserts: Arc::default(),
            insert_permits: Arc::new(Semaphore::new(1_000)),
            shutdown_tx: watch::channel(0).0,
        }
    }

    async fn run(&self, start: u64, end: u64, slot_list: Option<Vec<u64>>) -> Result<()> {
        let bigtable = self.bigtable.clone();
        let app = Router::new().fallback(move |request: Request| {
            let service = bigtable.clone();
            async move {
                let codec = tonic_prost::ProstCodec::default();
                let response = tonic::server::Grpc::new(codec)
                    .server_streaming(service, request)
                    .await;
                Ok::<_, Infallible>(response)
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::from(app))
                .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
        );
        let storage = LedgerStorage::new_for_emulator("test", "default", &endpoint, None)?;

        let (inserts, permits) = (self.inserts.clone(), self.insert_permits.clone());
        let app = Router::new().route(
            "/",
            post(move |body: Bytes| async move {
                permits.acquire().await.unwrap().forget();
                inserts.lock().unwrap().push(body);
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(async move { axum::serve(listener, app).await });
        let clickhouse = clickhouse::Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(clickhouse::Compression::None);

        timeout(
            DEADLINE,
            ingest_slots(
                &self.args,
                Arc::new(storage),
                clickhouse,
                SlotRange { start, end },
                slot_list,
                self.shutdown_tx.subscribe(),
            ),
        )
        .await
        .expect("ingest did not finish")
    }

    async fn fetch_started(&self) {
        while self.bigtable.fetches.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Which of `slots` reached ClickHouse.
    fn stored(&self, slots: impl IntoIterator<Item = u64>) -> Vec<u64> {
        let inserts = self.inserts.lock().unwrap();
        slots
            .into_iter()
            .filter(|slot| {
                let marker = blockhash(*slot);
                inserts.iter().any(|b| b.windows(32).any(|w| w == marker))
            })
            .collect()
    }
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl LogBuffer {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

fn capture_logs() -> (LogBuffer, tracing::subscriber::DefaultGuard) {
    let logs = LogBuffer::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn range_ingest_accepts_slots_without_a_block() {
    let existing = [100, 101, 104, 105, 109, 112];
    let harness = Harness::new(existing, &[]);

    harness.run(100, 112, None).await.expect("ingest");

    assert_eq!(harness.stored(100..=112), existing);
}

#[tokio::test]
async fn panicked_fetch_is_fatal_and_names_its_slots() {
    let harness = Harness::new(100..=114, &[(107, Cell::Panics)]);

    let err = harness.run(100, 114, None).await.expect_err("batch lost");

    let err = format!("{err:#}");
    assert!(err.contains("panicked"), "{err}");
    assert!(err.contains("slots 105..=109 (5 in batch)"), "{err}");
}

#[tokio::test]
async fn panicked_fetch_of_listed_slots_is_fatal() {
    let harness = Harness::new(100..=114, &[(107, Cell::Panics)]);

    let listed = Some((100..=114).collect());
    let err = harness.run(100, 114, listed).await.expect_err("batch lost");

    let err = format!("{err:#}");
    assert!(err.contains("slots 105..=109 (5 in batch)"), "{err}");
}

#[tokio::test]
async fn panicked_fetch_stops_the_rest_of_the_range() {
    let mut harness = Harness::new(100..=599, &[(100, Cell::Panics)]);
    harness.args.bigtable_fetch_concurrency = 1;

    let _ = harness.run(100, 599, None).await;

    let fetches = harness.bigtable.fetches.load(Ordering::Relaxed);
    assert!(fetches < 5, "{fetches} of 100 batches were fetched");
}

#[tokio::test]
async fn discovered_block_that_is_not_returned_is_fatal() {
    let harness = Harness::new(100..=114, &[(107, Cell::Dropped)]);

    let err = harness.run(100, 114, None).await.expect_err("block lost");

    let err = format!("{err:#}");
    assert!(err.contains("1 of 5"), "{err}");
    assert!(err.ends_with(": 107"), "{err}");
}

#[tokio::test]
async fn batch_that_returns_no_discovered_block_is_fatal() {
    let harness = Harness::new([], &[(100, Cell::Dropped), (103, Cell::Dropped)]);

    let err = harness.run(100, 110, None).await.expect_err("batch lost");

    let err = format!("{err:#}");
    assert!(err.ends_with(": 100, 103"), "{err}");
}

#[tokio::test]
async fn slot_list_warns_about_slots_that_are_not_returned() {
    let (logs, _guard) = capture_logs();
    // No row at 101; the row at 103 is dropped. The client reports both alike.
    let harness = Harness::new([100, 102], &[(103, Cell::Dropped)]);

    harness
        .run(100, 103, Some(vec![100, 101, 102, 103]))
        .await
        .expect("a listed slot may have no block");

    assert_eq!(harness.stored(100..=103), [100, 102]);
    let logs = logs.text();
    assert!(
        logs.lines()
            .any(|line| line.contains("WARN") && line.contains("101, 103")),
        "{logs}"
    );
}

#[tokio::test]
async fn long_lists_of_missing_slots_are_split_or_capped() {
    let (logs, _guard) = capture_logs();
    let mut harness = Harness::new(
        [],
        &(1..=150).map(|s| (s, Cell::Dropped)).collect::<Vec<_>>(),
    );
    harness.args.bigtable_fetch_batch_size = 500;

    let err = harness.run(1, 150, None).await.expect_err("blocks lost");
    let err = format!("{err:#}");
    assert!(err.ends_with(" 99, 100 and 50 more"), "{err}");

    let listed = Some((1..=150).collect());
    harness.run(1, 150, listed).await.expect("listed slots");
    let logs = logs.text();
    let warnings: Vec<_> = logs.lines().filter(|l| l.contains("WARN")).collect();
    assert_eq!(warnings.len(), 2, "{logs}");
    assert!(warnings[0].contains(" 99, 100"), "{logs}");
    assert!(warnings[1].contains("101, 102") && warnings[1].contains("149, 150"));
}

#[tokio::test]
async fn panicked_decode_is_an_error_that_names_its_slots() {
    let decode = |slot| {
        let cell = cell_value(slot, Cell::Block);
        let block = generated::ConfirmedBlock::decode(&cell[4..]).unwrap();
        (slot, ConfirmedBlock::try_from(block).unwrap())
    };
    let (result_tx, _result_rx) = mpsc::channel(1);

    // Sending the rows panics here, because it blocks an async thread.
    let err = decode_bigtable_batch(vec![decode(7), decode(9)], 1, false, &result_tx)
        .expect_err("decode panicked");

    let err = format!("{err:#}");
    assert!(err.contains("decode panicked for slots 7..=9"), "{err}");
}

/// Aborting the other fetch tasks must not cancel the report of the first error.
#[tokio::test]
async fn fetch_failure_is_reported_when_the_result_channel_is_full() {
    let mut harness = Harness::new(1..=200, &[(104, Cell::Panics)]);
    harness.args.bigtable_fetch_batch_size = 1;
    harness.args.flush_every_block = true;
    harness.bigtable.held_slot = Some(104);
    harness.insert_permits = Arc::new(Semaphore::new(0));

    let release = async {
        // ClickHouse is stalled, so the channel (100 batches) fills up.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        harness.bigtable.hold.add_permits(1);
        tokio::time::sleep(Duration::from_millis(500)).await;
        harness.insert_permits.add_permits(1_000);
    };
    let (result, ()) = tokio::join!(harness.run(1, 200, None), release);

    let err = format!("{:#}", result.expect_err("batch lost"));
    assert!(err.contains("104"), "{err}");
}

#[tokio::test]
async fn first_shutdown_signal_drains_in_flight_batches() {
    let mut harness = Harness::new(100..=104, &[]);
    harness.bigtable.held_slot = Some(100);

    let signal = async {
        harness.fetch_started().await;
        harness.shutdown_tx.send_replace(1);
        harness.bigtable.hold.add_permits(1);
    };
    let (result, ()) = tokio::join!(harness.run(100, 104, None), signal);

    result.expect("shutdown is not a failure");
    assert_eq!(harness.stored(100..=104), [100, 101, 102, 103, 104]);
}

#[tokio::test]
async fn aborting_fetches_on_the_second_shutdown_signal_is_not_a_failure() {
    let mut harness = Harness::new(100..=104, &[]);
    harness.bigtable.held_slot = Some(100);

    let signals = async {
        harness.fetch_started().await;
        // Let discovery finish, so that only the held fetch is left.
        tokio::time::sleep(Duration::from_millis(300)).await;
        harness.shutdown_tx.send_replace(2);
    };
    let (result, ()) = tokio::join!(harness.run(100, 104, None), signals);

    result.expect("shutdown is not a failure");
}
