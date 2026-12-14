// SPDX-License-Identifier: AGPL-3.0-only
//! CPU per complete getBlock and getTransaction response on synthetic blocks with long
//! instruction data. third_party/bs58/README.md shows how to compare two builds. Run alone:
//! cargo test --release -p superbank-rpc --locked base58_response_bench -- --ignored --nocapture

use super::{base_block_record, base_transaction_record};
use crate::clickhouse::{StoredBlockPayload, StoredBlockRecord, StoredTransactionRecord};
use crate::hydration::{hydrate_block_payload, hydrate_transaction_record};
use solana_transaction_status::{TransactionDetails, UiTransactionEncoding};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::Arc;

const SLOT: u64 = 400_000_000;
const LONG_DATA_LEN: usize = 3_900;
/// A case repeats until it used this much CPU, or `MAX_RUNS` times.
const MIN_CASE_CPU_SECONDS: f64 = 1.0;
const MAX_RUNS: usize = 25;
/// Outer instruction data lengths of non-vote transactions after the two compute budget ones.
const USER_DATA_LENS: [usize; 9] = [9, 9, 17, 24, 40, 64, 120, 230, 400];
const INNER_DATA_LENS: [usize; 6] = [9, 9, 17, 34, 72, 140];
const ENCODINGS: [(&str, UiTransactionEncoding); 3] = [
    ("json", UiTransactionEncoding::Json),
    ("jsonParsed", UiTransactionEncoding::JsonParsed),
    ("base64", UiTransactionEncoding::Base64),
];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn range(&mut self, low: usize, high_inclusive: usize) -> usize {
        low + (self.next() % (high_inclusive - low + 1) as u64) as usize
    }

    fn pick(&mut self, items: &[usize]) -> usize {
        items[self.range(0, items.len() - 1)]
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }

    fn array<const N: usize>(&mut self) -> [u8; N] {
        let mut out = [0u8; N];
        out.iter_mut().for_each(|byte| *byte = self.next() as u8);
        out
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Vote,
    User,
    /// One instruction with this many bytes of data for a program that no parser knows.
    Long(usize),
}

fn transaction(
    rng: &mut Rng,
    index: usize,
    kind: Kind,
    version: Option<u8>,
) -> StoredTransactionRecord {
    let mut record = base_transaction_record();
    let signature = rng.array::<64>();
    record.signature = signature;
    record.tx_signatures = vec![signature];
    record.slot = SLOT;
    record.slot_idx = index as u32;
    record.block_time = Some(1_765_000_000);
    record.tx_version = version;
    record.tx_recent_blockhash = rng.array();
    record.meta_fee = 5_000;
    let keys = match kind {
        Kind::Vote => 3,
        Kind::User => rng.range(12, 24),
        Kind::Long(_) => 5,
    };
    record.tx_account_keys = (0..keys).map(|_| rng.array()).collect();
    record.tx_num_readonly_unsigned_accounts = 2;
    record.meta_pre_balances = (0..keys as u64).map(|k| 9_000_000 + k).collect();
    record.meta_post_balances = (0..keys as u64).map(|k| 8_995_000 + k).collect();
    record.meta_inner_instructions_present = true;
    record.meta_log_messages_present = true;
    let program = keys as u8 - 1;
    let accounts = |rng: &mut Rng| -> Vec<u8> {
        let count = rng.range(2, (keys - 1).min(8));
        (0..count).map(|_| rng.range(0, keys - 2) as u8).collect()
    };
    let inner_group =
        |record: &mut StoredTransactionRecord, rng: &mut Rng, outer: u8, lens: &[usize]| {
            record.meta_inner_instructions_index.push(outer);
            record
                .meta_inner_instructions_program_id_index
                .push(vec![program; lens.len()]);
            record
                .meta_inner_instructions_accounts
                .push(lens.iter().map(|_| accounts(rng)).collect());
            record
                .meta_inner_instructions_data
                .push(lens.iter().map(|&len| rng.bytes(len)).collect());
            record
                .meta_inner_instructions_stack_height
                .push(vec![Some(2); lens.len()]);
        };
    match kind {
        Kind::Vote => {
            record.is_vote = true;
            record.tx_instructions_program_id_index = vec![program];
            record.tx_instructions_accounts = vec![vec![1, 0]];
            let len = rng.range(90, 140);
            record.tx_instructions_data = vec![rng.bytes(len)];
            record.meta_compute_units_consumed = Some(2_100);
        }
        Kind::User => {
            let outer = rng.range(3, 6);
            for position in 0..outer {
                let len = match position {
                    0 => 5,
                    1 => 9,
                    _ => rng.pick(&USER_DATA_LENS),
                };
                record
                    .tx_instructions_program_id_index
                    .push(rng.range(keys - 4, keys - 1) as u8);
                record.tx_instructions_accounts.push(accounts(rng));
                record.tx_instructions_data.push(rng.bytes(len));
            }
            for position in 2..outer {
                let lens: Vec<usize> = (0..rng.range(1, 4))
                    .map(|_| rng.pick(&INNER_DATA_LENS))
                    .collect();
                inner_group(&mut record, rng, position as u8, &lens);
            }
            record.meta_compute_units_consumed = Some(rng.range(20_000, 400_000) as u64);
        }
        Kind::Long(len) => {
            record.tx_instructions_program_id_index = vec![program];
            record.tx_instructions_accounts = vec![vec![0, 1, 2, 3]];
            record.tx_instructions_data = vec![rng.bytes(len)];
            let lens: Vec<usize> = (0..3).map(|_| rng.range(9, 40)).collect();
            inner_group(&mut record, rng, 0, &lens);
            record.meta_compute_units_consumed = Some(31);
        }
    }
    let lines = rng.range(2, 12);
    record.meta_log_messages = (0..lines)
        .map(|line| format!("Program log: synthetic transaction {index} line {line}"))
        .collect();
    record
}

/// Synthetic block with one transaction for each entry of `kinds`, and one fee reward.
fn block(seed: u64, kinds: &[(Kind, Option<u8>)]) -> StoredBlockRecord {
    let mut rng = Rng(seed);
    let mut block = base_block_record(SLOT);
    block.metadata.blockhash = rng.array();
    block.metadata.parent_blockhash = rng.array();
    block.metadata.block_time = Some(1_765_000_000);
    block.metadata.block_height = Some(SLOT - 20_000_000);
    block.metadata.executed_transaction_count = kinds.len() as u64;
    block.metadata.entry_count = 64;
    block.metadata.rewards_present = true;
    block.metadata.rewards_pubkey.push(rng.array());
    block.metadata.rewards_lamports.push(12_345_678);
    block.metadata.rewards_post_balance.push(98_765_432_100);
    block.metadata.rewards_type.push(Some("Fee".to_string()));
    block.metadata.rewards_commission.push(None);
    block.transactions = kinds
        .iter()
        .enumerate()
        .map(|(index, &(kind, version))| transaction(&mut rng, index, kind, version))
        .collect();
    block
}

/// 70% votes; the other transactions are v0 when `v0` says so for their index.
fn normal_kinds(
    rng: &mut Rng,
    count: usize,
    v0: impl Fn(usize) -> bool,
) -> Vec<(Kind, Option<u8>)> {
    (0..count)
        .map(|index| match rng.range(0, 9) {
            0..=6 => (Kind::Vote, None),
            _ => (Kind::User, v0(index).then_some(0)),
        })
        .collect()
}

struct BlockCase {
    name: &'static str,
    block: StoredBlockRecord,
    /// Runs rewards on and off and both version settings; otherwise rewards on and version 0 only.
    full_matrix: bool,
}

fn blocks() -> Vec<BlockCase> {
    let mut rng = Rng(753);
    let normal = normal_kinds(&mut rng, 1_300, |_| true);
    let heavy = vec![(Kind::Long(LONG_DATA_LEN), None); 2_200];
    // Legacy only in the first half, so a request without a version fails halfway.
    let mut mixed = normal_kinds(&mut rng, 1_500, |index| index >= 750);
    for index in (0..mixed.len()).step_by(7) {
        mixed[index] = (Kind::Long(LONG_DATA_LEN), None);
    }
    let wide = vec![(Kind::Long(1_000), None); 8_600];
    let mut one_long = normal_kinds(&mut rng, 1_300, |_| true);
    one_long[650] = (Kind::Long(LONG_DATA_LEN), None);
    vec![
        BlockCase {
            name: "normal",
            block: block(1, &normal),
            full_matrix: true,
        },
        BlockCase {
            name: "heavy",
            block: block(2, &heavy),
            full_matrix: true,
        },
        BlockCase {
            name: "mixed",
            block: block(3, &mixed),
            full_matrix: true,
        },
        BlockCase {
            name: "wide",
            block: block(4, &wide),
            full_matrix: false,
        },
        BlockCase {
            name: "one_long",
            block: block(5, &one_long),
            full_matrix: false,
        },
    ]
}

/// Total bytes, largest and sum of squared lengths of Base58 instruction data.
#[derive(Default)]
struct DataStats {
    total: u64,
    max: u64,
    sum_squares: u64,
}

impl DataStats {
    fn add(&mut self, len: usize) {
        let len = len as u64;
        self.total += len;
        self.max = self.max.max(len);
        self.sum_squares += len * len;
    }
}

/// Outer and inner instruction data, then inner data only (what base64 still encodes in Base58).
fn data_stats(block: &StoredBlockRecord) -> (DataStats, DataStats) {
    let (mut all, mut inner) = (DataStats::default(), DataStats::default());
    for record in &block.transactions {
        record
            .tx_instructions_data
            .iter()
            .for_each(|data| all.add(data.len()));
        for data in record.meta_inner_instructions_data.iter().flatten() {
            all.add(data.len());
            inner.add(data.len());
        }
    }
    (all, inner)
}

fn thread_cpu_seconds() -> f64 {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a valid, writable timespec for the duration of the call.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    assert_eq!(status, 0, "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed");
    time.tv_sec as f64 + time.tv_nsec as f64 / 1e9
}

/// Least CPU seconds of one call, the number of calls, and the last result. Other load
/// on the host only adds time, so the least is the most stable.
fn measure<T>(mut call: impl FnMut() -> T) -> (f64, usize, T) {
    let (mut least, mut total, mut runs) = (f64::MAX, 0.0, 0);
    loop {
        let started = thread_cpu_seconds();
        let result = black_box(call());
        let used = thread_cpu_seconds() - started;
        least = least.min(used);
        total += used;
        runs += 1;
        if runs >= MAX_RUNS || total >= MIN_CASE_CPU_SECONDS {
            return (least, runs, result);
        }
    }
}

struct CaseResult {
    outcome: String,
    len: usize,
    digest: String,
    cpu: f64,
}

fn case_result(result: Result<Vec<u8>, String>, cpu: f64) -> CaseResult {
    let (outcome, bytes) = match result {
        Ok(bytes) => ("ok".to_string(), bytes),
        Err(error) => (format!("err:{error}"), Vec::new()),
    };
    CaseResult {
        len: bytes.len(),
        digest: blake3::hash(if bytes.is_empty() {
            outcome.as_bytes()
        } else {
            &bytes
        })
        .to_hex()
        .to_string(),
        outcome,
        cpu,
    }
}

fn run_cases() -> BTreeMap<String, CaseResult> {
    let mut results = BTreeMap::new();
    for case in blocks() {
        let (all, inner) = data_stats(&case.block);
        println!(
            "block {} txs={} data_total={} data_max={} data_sum_squares={} inner_total={} inner_max={} inner_sum_squares={}",
            case.name,
            case.block.transactions.len(),
            all.total,
            all.max,
            all.sum_squares,
            inner.total,
            inner.max,
            inner.sum_squares
        );
        let metadata = case.block.metadata.clone();
        let transactions: Vec<_> = case
            .block
            .transactions
            .iter()
            .cloned()
            .map(Arc::new)
            .collect();
        let versions: &[Option<u8>] = if case.full_matrix {
            &[Some(0), None]
        } else {
            &[Some(0)]
        };
        let rewards: &[bool] = if case.full_matrix {
            &[true, false]
        } else {
            &[true]
        };
        for &(encoding_name, encoding) in &ENCODINGS {
            for &version in versions {
                for &show_rewards in rewards {
                    let (cpu, runs, result) = measure(|| {
                        let payload = StoredBlockPayload::SharedFull {
                            metadata: metadata.clone(),
                            transactions: transactions.clone(),
                        };
                        hydrate_block_payload(
                            payload,
                            encoding,
                            TransactionDetails::Full,
                            show_rewards,
                            version,
                        )
                        .map(|block| serde_json::to_vec(&block).expect("serialize block"))
                        .map_err(|error| format!("{error:?}"))
                    });
                    let name = format!(
                        "getBlock/{}/{encoding_name}/rewards={}/version={}",
                        case.name,
                        if show_rewards { "on" } else { "off" },
                        version.map_or("unset".to_string(), |v| v.to_string()),
                    );
                    let result = case_result(result, cpu);
                    println!(
                        "case {name} runs={runs} cpu_s={cpu:.6} bytes={} {}",
                        result.len, result.outcome
                    );
                    results.insert(name, result);
                }
            }
        }
    }

    let mut rng = Rng(3_900);
    for (name, kind) in [("long", Kind::Long(LONG_DATA_LEN)), ("user", Kind::User)] {
        let record = transaction(&mut rng, 0, kind, Some(0));
        for &(encoding_name, encoding) in &ENCODINGS {
            let (cpu, runs, result) = measure(|| {
                hydrate_transaction_record(&record, encoding, Some(0))
                    .map(|tx| serde_json::to_vec(&tx).expect("serialize transaction"))
                    .map_err(|error| format!("{error:?}"))
            });
            let name = format!("getTransaction/{name}/{encoding_name}/version=0");
            let result = case_result(result, cpu);
            println!(
                "case {name} runs={runs} cpu_s={cpu:.6} bytes={} {}",
                result.len, result.outcome
            );
            results.insert(name, result);
        }
    }

    // Keys, signatures, the shortest grouped input and one long instruction.
    for (len, count) in [(32, 16_384), (64, 4_096), (65, 4_096), (3_900, 64)] {
        let inputs: Vec<Vec<u8>> = (0..count).map(|_| rng.bytes(len)).collect();
        let (cpu, runs, encoded) = measure(|| {
            inputs
                .iter()
                .map(|input| bs58::encode(black_box(input)).into_string())
                .collect::<Vec<_>>()
        });
        let name = format!("bs58_encode/{len}_bytes");
        let result = case_result(Ok(encoded.concat().into_bytes()), cpu / count as f64);
        println!(
            "case {name} runs={runs} ns_per_encode={:.1}",
            result.cpu * 1e9
        );
        results.insert(name, result);
    }
    results
}

fn save(path: &str, results: &BTreeMap<String, CaseResult>) {
    let mut out = String::from("case\toutcome\tbytes\tblake3\tcpu_seconds\n");
    for (name, result) in results {
        out.push_str(&format!(
            "{name}\t{}\t{}\t{}\t{:.9}\n",
            result.outcome, result.len, result.digest, result.cpu
        ));
    }
    std::fs::write(path, out).expect("write bench results");
}

fn compare(path: &str, results: &BTreeMap<String, CaseResult>) {
    let saved = std::fs::read_to_string(path).expect("read saved bench results");
    let mut compared = 0;
    println!(
        "{:<52} {:>12} {:>12} {:>8}",
        "case", "before_s", "after_s", "speedup"
    );
    for line in saved.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [name, outcome, len, digest, cpu] = fields[..] else {
            panic!("malformed saved line: {line}");
        };
        let result = results
            .get(name)
            .unwrap_or_else(|| panic!("{name} missing in this run"));
        assert_eq!(result.outcome, outcome, "{name}: outcome differs");
        assert_eq!(result.len.to_string(), len, "{name}: length differs");
        assert_eq!(result.digest, digest, "{name}: bytes differ");
        let before: f64 = cpu.parse().expect("saved CPU seconds");
        println!(
            "{name:<52} {before:>12.6} {:>12.6} {:>7.1}x",
            result.cpu,
            before / result.cpu
        );
        compared += 1;
    }
    assert_eq!(compared, results.len(), "case lists differ");
    println!("{compared} responses and errors are byte-identical to {path}");
}

#[test]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
fn base58_response_bench() {
    let results = run_cases();
    if let Ok(path) = std::env::var("BASE58_BENCH_SAVE") {
        save(&path, &results);
    }
    if let Ok(path) = std::env::var("BASE58_BENCH_COMPARE") {
        compare(&path, &results);
    }
}
