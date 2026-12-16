// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Incremental `RowBinaryWithNamesAndTypes` decoder for block metadata rows that carry
//! reward arrays.
//!
//! Before partitioned epoch rewards, the first block of an epoch stored every stake
//! reward in one row: up to about 1.4 M array elements, or 75 MB of RowBinary. The
//! `clickhouse` crate's `RowCursor` retries a row from its first byte each time a
//! response chunk arrives (1 MiB per LZ4 block), so one row of `S` bytes costs about
//! `S² / 2 MiB` of deserialization: tens of seconds at that size.
//!
//! This decoder reads the same response bytes, sent for the same request, but retries
//! an incomplete row only once the buffered bytes have doubled since the last attempt.
//! Total decode work is then at most about twice the row size plus one chunk.
//!
//! The header is validated the way the crate validates a `#[derive(Row)]` struct with
//! these fields: every selected column must be known, present once and of a type the field accepts
//! (`LowCardinality` is transparent; `bool` accepts `Bool` or `UInt8`). Unlike the crate,
//! the columns may arrive in any order without a slower path.

use bytes::{Buf, BytesMut};
use clickhouse_types::{DataTypeNode, error::TypesError, parse_rbwnat_columns_header};
use serde_bytes::ByteBuf;

use super::rows::map_block_footer;
use super::types::BlockMetadataRecord;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// The buffered bytes end inside the header or a row.
    NotEnoughData,
    /// The response does not match the expected schema or encoding.
    Invalid(String),
}

type DecodeResult<T> = Result<T, DecodeError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Field {
    Slot,
    ParentSlot,
    Blockhash,
    ParentBlockhash,
    BlockTime,
    BlockHeight,
    ExecutedTransactionCount,
    EntryCount,
    RewardsNumPartitions,
    BlockProducerTimeNanos,
    BlockUserAgent,
    RewardsPresent,
    RewardsPubkey,
    RewardsLamports,
    RewardsPostBalance,
    RewardsType,
    RewardsCommission,
    RewardsCommissionBps,
}

const FIELDS: [(&str, Field); 18] = [
    ("slot", Field::Slot),
    ("parent_slot", Field::ParentSlot),
    ("blockhash", Field::Blockhash),
    ("parent_blockhash", Field::ParentBlockhash),
    ("block_time", Field::BlockTime),
    ("block_height", Field::BlockHeight),
    (
        "executed_transaction_count",
        Field::ExecutedTransactionCount,
    ),
    ("entry_count", Field::EntryCount),
    ("rewards_num_partitions", Field::RewardsNumPartitions),
    ("block_producer_time_nanos", Field::BlockProducerTimeNanos),
    ("block_user_agent", Field::BlockUserAgent),
    ("rewards_present", Field::RewardsPresent),
    ("rewards_pubkey", Field::RewardsPubkey),
    ("rewards_lamports", Field::RewardsLamports),
    ("rewards_post_balance", Field::RewardsPostBalance),
    ("rewards_type", Field::RewardsType),
    ("rewards_commission", Field::RewardsCommission),
    ("rewards_commission_bps", Field::RewardsCommissionBps),
];

fn strip_low_cardinality(node: &DataTypeNode) -> &DataTypeNode {
    match node {
        DataTypeNode::LowCardinality(inner) => strip_low_cardinality(inner),
        other => other,
    }
}

fn nullable_of(node: &DataTypeNode) -> Option<&DataTypeNode> {
    match strip_low_cardinality(node) {
        DataTypeNode::Nullable(inner) => Some(strip_low_cardinality(inner)),
        _ => None,
    }
}

fn array_of(node: &DataTypeNode) -> Option<&DataTypeNode> {
    match strip_low_cardinality(node) {
        DataTypeNode::Array(inner) => Some(strip_low_cardinality(inner)),
        _ => None,
    }
}

fn is_hash(node: &DataTypeNode) -> bool {
    matches!(strip_low_cardinality(node), DataTypeNode::FixedString(32))
}

fn type_accepted(field: Field, node: &DataTypeNode) -> bool {
    use DataTypeNode as T;
    let plain = strip_low_cardinality(node);
    match field {
        Field::Slot | Field::ParentSlot | Field::ExecutedTransactionCount | Field::EntryCount => {
            plain == &T::UInt64
        }
        Field::Blockhash | Field::ParentBlockhash => is_hash(node),
        Field::BlockTime => nullable_of(node) == Some(&T::Int64),
        Field::BlockHeight | Field::RewardsNumPartitions | Field::BlockProducerTimeNanos => {
            nullable_of(node) == Some(&T::UInt64)
        }
        Field::BlockUserAgent => nullable_of(node) == Some(&T::String),
        Field::RewardsPresent => matches!(plain, T::Bool | T::UInt8),
        Field::RewardsPubkey => array_of(node).is_some_and(is_hash),
        Field::RewardsLamports => array_of(node) == Some(&T::Int64),
        Field::RewardsPostBalance => array_of(node) == Some(&T::UInt64),
        Field::RewardsType => array_of(node).and_then(nullable_of) == Some(&T::String),
        Field::RewardsCommission => array_of(node).and_then(nullable_of) == Some(&T::UInt8),
        Field::RewardsCommissionBps => array_of(node).and_then(nullable_of) == Some(&T::UInt16),
    }
}

/// Maps the response header onto the record's fields, in response column order.
fn plan_columns(header: &[clickhouse_types::Column]) -> DecodeResult<Vec<Field>> {
    let mut plan = Vec::with_capacity(header.len());
    for column in header {
        let Some(&(_, field)) = FIELDS.iter().find(|(name, _)| *name == column.name) else {
            return Err(DecodeError::Invalid(format!(
                "unexpected column `{}` in block metadata response",
                column.name
            )));
        };
        if plan.contains(&field) {
            return Err(DecodeError::Invalid(format!(
                "duplicate column `{}` in block metadata response",
                column.name
            )));
        }
        if !type_accepted(field, &column.data_type) {
            return Err(DecodeError::Invalid(format!(
                "column `{}` has type {}, which block metadata cannot decode",
                column.name, column.data_type
            )));
        }
        plan.push(field);
    }
    if let Some((name, _)) = FIELDS.iter().find(|(_, field)| !plan.contains(field)) {
        return Err(DecodeError::Invalid(format!(
            "column `{name}` is missing from the block metadata response"
        )));
    }
    Ok(plan)
}

/// A bounds-checked reader over the buffered bytes. Running out of bytes is
/// [`DecodeError::NotEnoughData`], never a panic.
struct Reader<'a> {
    input: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> DecodeResult<&'a [u8]> {
        if self.input.len() < len {
            return Err(DecodeError::NotEnoughData);
        }
        let (head, tail) = self.input.split_at(len);
        self.input = tail;
        Ok(head)
    }

    fn u8(&mut self) -> DecodeResult<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> DecodeResult<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> DecodeResult<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> DecodeResult<i64> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn hash(&mut self) -> DecodeResult<[u8; 32]> {
        Ok(self.take(32)?.try_into().unwrap())
    }

    fn bool(&mut self) -> DecodeResult<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(DecodeError::Invalid(format!(
                "invalid bool encoding {other} in block metadata response"
            ))),
        }
    }

    fn leb128(&mut self) -> DecodeResult<u64> {
        let mut value = 0u64;
        for index in 0..10 {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7f) << (7 * index);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(DecodeError::Invalid(
            "variable-length integer is longer than 10 bytes".to_string(),
        ))
    }

    /// Reads an element count and checks that the elements can still fit: each needs at
    /// least `min_element_size` bytes. A count beyond the buffered bytes waits for more
    /// data instead of reserving memory it cannot fill yet.
    fn len(&mut self, min_element_size: usize) -> DecodeResult<usize> {
        let len = usize::try_from(self.leb128()?)
            .map_err(|_| DecodeError::Invalid("length does not fit in usize".to_string()))?;
        if len.saturating_mul(min_element_size) > self.input.len() {
            return Err(DecodeError::NotEnoughData);
        }
        Ok(len)
    }

    fn null_flag(&mut self) -> DecodeResult<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(DecodeError::Invalid(format!(
                "invalid Nullable flag {other} in block metadata response"
            ))),
        }
    }

    fn bytes(&mut self) -> DecodeResult<&'a [u8]> {
        let len = self.len(1)?;
        self.take(len)
    }

    fn string(&mut self) -> DecodeResult<String> {
        let bytes = self.bytes()?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|err| DecodeError::Invalid(format!("invalid UTF-8 in String column: {err}")))
    }

    fn nullable<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> DecodeResult<T>,
    ) -> DecodeResult<Option<T>> {
        if self.null_flag()? {
            Ok(None)
        } else {
            read(self).map(Some)
        }
    }

    fn array<T>(
        &mut self,
        min_element_size: usize,
        mut read: impl FnMut(&mut Self) -> DecodeResult<T>,
    ) -> DecodeResult<Vec<T>> {
        let len = self.len(min_element_size)?;
        let mut values = Vec::with_capacity(len);
        for _ in 0..len {
            values.push(read(self)?);
        }
        Ok(values)
    }
}

/// Decodes one row laid out as `plan`. Returns the record and the bytes it used.
fn decode_row(plan: &[Field], input: &[u8]) -> DecodeResult<(BlockMetadataRecord, usize)> {
    let mut reader = Reader { input };
    let mut record = BlockMetadataRecord {
        slot: 0,
        parent_slot: 0,
        blockhash: [0; 32],
        parent_blockhash: [0; 32],
        block_time: None,
        block_height: None,
        executed_transaction_count: 0,
        entry_count: 0,
        rewards_present: false,
        rewards_pubkey: Vec::new(),
        rewards_lamports: Vec::new(),
        rewards_post_balance: Vec::new(),
        rewards_type: Vec::new(),
        rewards_commission: Vec::new(),
        rewards_commission_bps: Vec::new(),
        rewards_num_partitions: None,
        footer: None,
    };
    let mut producer_time = None;
    let mut user_agent = None;
    for field in plan {
        match field {
            Field::Slot => record.slot = reader.u64()?,
            Field::ParentSlot => record.parent_slot = reader.u64()?,
            Field::Blockhash => record.blockhash = reader.hash()?,
            Field::ParentBlockhash => record.parent_blockhash = reader.hash()?,
            Field::BlockTime => record.block_time = reader.nullable(Reader::i64)?,
            Field::BlockHeight => record.block_height = reader.nullable(Reader::u64)?,
            Field::ExecutedTransactionCount => record.executed_transaction_count = reader.u64()?,
            Field::EntryCount => record.entry_count = reader.u64()?,
            Field::RewardsNumPartitions => {
                record.rewards_num_partitions = reader.nullable(Reader::u64)?
            }
            Field::BlockProducerTimeNanos => producer_time = reader.nullable(Reader::u64)?,
            Field::BlockUserAgent => {
                user_agent = reader.nullable(|r| r.bytes().map(|b| ByteBuf::from(b.to_vec())))?
            }
            Field::RewardsPresent => record.rewards_present = reader.bool()?,
            Field::RewardsPubkey => record.rewards_pubkey = reader.array(32, Reader::hash)?,
            Field::RewardsLamports => record.rewards_lamports = reader.array(8, Reader::i64)?,
            Field::RewardsPostBalance => {
                record.rewards_post_balance = reader.array(8, Reader::u64)?
            }
            Field::RewardsType => {
                record.rewards_type = reader.array(1, |r| r.nullable(Reader::string))?
            }
            Field::RewardsCommission => {
                record.rewards_commission = reader.array(1, |r| r.nullable(Reader::u8))?
            }
            Field::RewardsCommissionBps => {
                record.rewards_commission_bps = reader.array(1, |r| r.nullable(Reader::u16))?
            }
        }
    }
    record.footer = map_block_footer(producer_time, user_agent);
    Ok((record, input.len() - reader.input.len()))
}

/// Buffers response chunks and yields block metadata rows as they complete.
///
/// Feed every chunk with [`Self::push`], then drain [`Self::next_row`] until it returns
/// `Ok(None)`; after the last chunk call it with `end_of_stream` set. Bytes are kept
/// until the row they belong to is complete.
pub(crate) struct MetadataRowStream {
    buffer: BytesMut,
    plan: Option<Vec<Field>>,
    /// No new attempt is made until this many bytes are buffered.
    retry_at: usize,
    attempts: u64,
}

impl MetadataRowStream {
    pub(crate) fn new() -> Self {
        Self {
            buffer: BytesMut::new(),
            plan: None,
            retry_at: 0,
            attempts: 0,
        }
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) {
        self.buffer.extend_from_slice(chunk);
    }

    /// Decode attempts made so far, including failed ones.
    #[cfg(test)]
    fn attempts(&self) -> u64 {
        self.attempts
    }

    pub(crate) fn next_row(
        &mut self,
        end_of_stream: bool,
    ) -> DecodeResult<Option<BlockMetadataRecord>> {
        if !end_of_stream && self.buffer.len() < self.retry_at {
            return Ok(None);
        }
        if self.plan.is_none() {
            if self.buffer.is_empty() && !end_of_stream {
                return Ok(None);
            }
            self.attempts += 1;
            let mut slice = &self.buffer[..];
            match parse_rbwnat_columns_header(&mut slice) {
                Ok(columns) => {
                    let used = self.buffer.len() - slice.remaining();
                    self.plan = Some(plan_columns(&columns)?);
                    self.buffer.advance(used);
                    self.retry_at = 0;
                }
                Err(TypesError::NotEnoughData(_)) => return self.wait_for_more(end_of_stream),
                Err(err) => {
                    return Err(DecodeError::Invalid(format!(
                        "invalid block metadata response header: {err}"
                    )));
                }
            }
        }
        if self.buffer.is_empty() {
            return Ok(None);
        }
        let plan = self.plan.as_deref().expect("header parsed above");
        self.attempts += 1;
        match decode_row(plan, &self.buffer) {
            Ok((record, used)) => {
                self.buffer.advance(used);
                self.retry_at = 0;
                Ok(Some(record))
            }
            Err(DecodeError::NotEnoughData) => self.wait_for_more(end_of_stream),
            Err(err) => Err(err),
        }
    }

    fn wait_for_more(&mut self, end_of_stream: bool) -> DecodeResult<Option<BlockMetadataRecord>> {
        if end_of_stream {
            return Err(if self.plan.is_none() {
                DecodeError::Invalid("block metadata response has no columns header".to_string())
            } else {
                DecodeError::Invalid(format!(
                    "block metadata response ends inside a row ({} bytes left)",
                    self.buffer.len()
                ))
            });
        }
        // Doubling keeps the total retry work linear in the size of the row.
        self.retry_at = self
            .buffer
            .len()
            .saturating_mul(2)
            .max(self.buffer.len() + 1);
        Ok(None)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const QUERY_COLUMNS: [(&str, &str); 18] = [
        ("slot", "UInt64"),
        ("parent_slot", "UInt64"),
        ("blockhash", "FixedString(32)"),
        ("parent_blockhash", "FixedString(32)"),
        ("block_time", "Nullable(Int64)"),
        ("block_height", "Nullable(UInt64)"),
        ("executed_transaction_count", "UInt64"),
        ("entry_count", "UInt64"),
        ("rewards_num_partitions", "Nullable(UInt64)"),
        ("block_producer_time_nanos", "Nullable(UInt64)"),
        ("block_user_agent", "Nullable(String)"),
        ("rewards_present", "UInt8"),
        ("rewards_pubkey", "Array(FixedString(32))"),
        ("rewards_lamports", "Array(Int64)"),
        ("rewards_post_balance", "Array(UInt64)"),
        ("rewards_type", "Array(Nullable(String))"),
        ("rewards_commission", "Array(Nullable(UInt8))"),
        ("rewards_commission_bps", "Array(Nullable(UInt16))"),
    ];

    fn leb(mut value: u64, out: &mut Vec<u8>) {
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    fn string(value: &[u8], out: &mut Vec<u8>) {
        leb(value.len() as u64, out);
        out.extend_from_slice(value);
    }

    pub(crate) fn header(columns: &[(&str, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        leb(columns.len() as u64, &mut out);
        for (name, _) in columns {
            string(name.as_bytes(), &mut out);
        }
        for (_, data_type) in columns {
            string(data_type.as_bytes(), &mut out);
        }
        out
    }

    pub(crate) fn reward_type(i: usize) -> Option<&'static str> {
        match i % 3 {
            0 => None,
            1 => Some("Staking"),
            _ => Some("Voting"),
        }
    }

    /// One row in the query's column order with `rewards` reward entries.
    pub(crate) fn row(slot: u64, rewards: usize) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(slot.to_le_bytes());
        out.extend((slot - 1).to_le_bytes());
        out.extend([b'b'; 32]);
        out.extend([b'p'; 32]);
        out.push(0);
        out.extend(1_700_000_000i64.to_le_bytes());
        out.push(0);
        out.extend((slot + 10).to_le_bytes());
        out.extend(3u64.to_le_bytes());
        out.extend(64u64.to_le_bytes());
        out.push(1); // rewards_num_partitions NULL
        out.push(0);
        out.extend(7u64.to_le_bytes());
        out.push(0);
        string(b"agave/v1.18.15", &mut out);
        out.push(u8::from(rewards > 0));
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            let mut key = [b'k'; 32];
            key[..8].copy_from_slice(&(i as u64).to_le_bytes());
            out.extend(key);
        }
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            out.extend((i as i64 * 3).to_le_bytes());
        }
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            out.extend((i as u64 * 5).to_le_bytes());
        }
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            match reward_type(i) {
                None => out.push(1),
                Some(value) => {
                    out.push(0);
                    string(value.as_bytes(), &mut out);
                }
            }
        }
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            if i % 2 == 0 {
                out.push(1);
            } else {
                out.push(0);
                out.push((i % 101) as u8);
            }
        }
        leb(rewards as u64, &mut out);
        for i in 0..rewards {
            if i % 5 == 0 {
                out.push(1);
            } else {
                out.push(0);
                out.extend(((i % 10_001) as u16).to_le_bytes());
            }
        }
        out
    }

    pub(crate) fn assert_row(record: &BlockMetadataRecord, slot: u64, rewards: usize) {
        assert_eq!(record.slot, slot);
        assert_eq!(record.parent_slot, slot - 1);
        assert_eq!(record.blockhash, [b'b'; 32]);
        assert_eq!(record.parent_blockhash, [b'p'; 32]);
        assert_eq!(record.block_time, Some(1_700_000_000));
        assert_eq!(record.block_height, Some(slot + 10));
        assert_eq!(record.executed_transaction_count, 3);
        assert_eq!(record.entry_count, 64);
        assert_eq!(record.rewards_num_partitions, None);
        assert_eq!(record.rewards_present, rewards > 0);
        let footer = record.footer.as_ref().expect("footer");
        assert_eq!(footer.block_producer_time_nanos, 7);
        assert_eq!(footer.block_user_agent, "agave/v1.18.15");
        assert_eq!(record.rewards_pubkey.len(), rewards);
        assert_eq!(record.rewards_lamports.len(), rewards);
        assert_eq!(record.rewards_post_balance.len(), rewards);
        assert_eq!(record.rewards_type.len(), rewards);
        assert_eq!(record.rewards_commission.len(), rewards);
        assert_eq!(record.rewards_commission_bps.len(), rewards);
        for i in 0..rewards {
            let mut key = [b'k'; 32];
            key[..8].copy_from_slice(&(i as u64).to_le_bytes());
            assert_eq!(record.rewards_pubkey[i], key);
            assert_eq!(record.rewards_lamports[i], i as i64 * 3);
            assert_eq!(record.rewards_post_balance[i], i as u64 * 5);
            assert_eq!(record.rewards_type[i].as_deref(), reward_type(i));
            assert_eq!(
                record.rewards_commission[i],
                (i % 2 != 0).then_some((i % 101) as u8)
            );
            assert_eq!(
                record.rewards_commission_bps[i],
                (i % 5 != 0).then_some((i % 10_001) as u16)
            );
        }
    }

    /// Feeds `body` in `chunk`-sized pieces and collects every row.
    fn decode_chunked(body: &[u8], chunk: usize) -> (DecodeResult<Vec<BlockMetadataRecord>>, u64) {
        let mut stream = MetadataRowStream::new();
        let mut rows = Vec::new();
        let mut pieces = body.chunks(chunk.max(1));
        loop {
            let piece = pieces.next();
            let end_of_stream = piece.is_none();
            if let Some(piece) = piece {
                stream.push(piece);
            }
            loop {
                match stream.next_row(end_of_stream) {
                    Ok(Some(row)) => rows.push(row),
                    Ok(None) => break,
                    Err(err) => return (Err(err), stream.attempts()),
                }
            }
            if end_of_stream {
                return (Ok(rows), stream.attempts());
            }
        }
    }

    #[test]
    fn decodes_rows_split_at_every_boundary() {
        let mut body = header(&QUERY_COLUMNS);
        body.extend(row(100, 0));
        body.extend(row(101, 9));
        body.extend(row(102, 1));
        for chunk in [1, 2, 3, 7, 64, body.len()] {
            let (rows, _) = decode_chunked(&body, chunk);
            let rows = rows.unwrap_or_else(|err| panic!("chunk {chunk}: {err:?}"));
            assert_eq!(rows.len(), 3, "chunk {chunk}");
            assert_row(&rows[0], 100, 0);
            assert_row(&rows[1], 101, 9);
            assert_row(&rows[2], 102, 1);
        }
    }

    #[test]
    fn header_only_response_has_no_rows() {
        let body = header(&QUERY_COLUMNS);
        let (rows, _) = decode_chunked(&body, 5);
        assert!(rows.unwrap().is_empty());
    }

    #[test]
    fn columns_may_arrive_in_any_order() {
        // Reverse the column order, and the row's value order with it.
        let mut columns = QUERY_COLUMNS;
        columns.swap(0, 1);
        let mut body = header(&columns);
        let mut row = row(200, 4);
        row[..16].rotate_left(8);
        body.extend(&row);
        let (rows, _) = decode_chunked(&body, 3);
        let rows = rows.unwrap();
        assert_row(&rows[0], 200, 4);
    }

    #[test]
    fn accepts_bool_and_low_cardinality_variants() {
        let mut columns = QUERY_COLUMNS;
        columns[11].1 = "Bool";
        columns[15].1 = "Array(LowCardinality(Nullable(String)))";
        let mut body = header(&columns);
        body.extend(row(300, 3));
        let (rows, _) = decode_chunked(&body, 4);
        assert_row(&rows.unwrap()[0], 300, 3);
    }

    #[test]
    fn rejects_schema_mismatches() {
        let cases: [(usize, &str, &str); 3] = [
            (0, "slot", "UInt32"),
            (12, "rewards_pubkey", "Array(String)"),
            (11, "rewards_present", "UInt16"),
        ];
        for (index, name, data_type) in cases {
            let mut columns = QUERY_COLUMNS;
            columns[index] = (name, data_type);
            let (rows, _) = decode_chunked(&header(&columns), 8);
            assert!(
                matches!(rows, Err(DecodeError::Invalid(ref message)) if message.contains(name)),
                "{name} {data_type}: {rows:?}"
            );
        }
        let mut columns = QUERY_COLUMNS;
        columns[3] = ("bank_hash", "Nullable(FixedString(32))");
        assert!(matches!(
            decode_chunked(&header(&columns), 8).0,
            Err(DecodeError::Invalid(_))
        ));
        let missing = &QUERY_COLUMNS[..17];
        assert!(matches!(
            decode_chunked(&header(missing), 8).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("rewards_commission_bps")
        ));
        let mut duplicate = QUERY_COLUMNS.to_vec();
        duplicate.push(("slot", "UInt64"));
        assert!(matches!(
            decode_chunked(&header(&duplicate), 8).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("duplicate")
        ));
    }

    #[test]
    fn rejects_truncated_and_corrupt_rows() {
        let mut body = header(&QUERY_COLUMNS);
        body.extend(row(400, 5));
        let truncated = &body[..body.len() - 1];
        assert!(matches!(
            decode_chunked(truncated, 16).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("ends inside a row")
        ));
        assert!(matches!(
            decode_chunked(&[], 16).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("no columns header")
        ));

        // rewards_present (offset: fixed fields, user agent) set to 2.
        let header_len = header(&QUERY_COLUMNS).len();
        let present_offset = header_len + 8 + 8 + 32 + 32 + 9 + 9 + 8 + 8 + 1 + 9 + 1 + 15;
        let mut corrupt = body.clone();
        assert_eq!(corrupt[present_offset], 1);
        corrupt[present_offset] = 2;
        assert!(matches!(
            decode_chunked(&corrupt, 16).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("bool")
        ));

        // An absurd array length waits for data that never comes, then fails cleanly
        // without reserving memory for it.
        let mut huge = header(&QUERY_COLUMNS);
        let mut row = row(401, 0);
        let len_offset = row.len() - 6;
        row.truncate(len_offset);
        row.extend([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]);
        huge.extend(row);
        assert!(matches!(
            decode_chunked(&huge, 16).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("ends inside a row")
        ));
    }

    #[test]
    fn invalid_utf8_in_reward_type_is_rejected() {
        let mut body = header(&QUERY_COLUMNS);
        let mut row = row(500, 2);
        let position = row
            .windows(7)
            .position(|window| window == b"Staking")
            .expect("reward type");
        row[position] = 0xff;
        body.extend(row);
        assert!(matches!(
            decode_chunked(&body, 32).0,
            Err(DecodeError::Invalid(ref message)) if message.contains("UTF-8")
        ));
    }

    /// The fix itself: attempts grow with the logarithm of the row size, not with the
    /// number of chunks. A 1 M-reward row in 1 MiB chunks is about 60 chunks.
    #[test]
    fn large_row_is_retried_logarithmically() {
        let rewards = 1_000_000;
        let mut body = header(&QUERY_COLUMNS);
        body.extend(row(600, rewards));
        let chunks = body.len().div_ceil(1 << 20) as u64;
        let (rows, attempts) = decode_chunked(&body, 1 << 20);
        let rows = rows.unwrap();
        assert_eq!(rows.len(), 1);
        assert_row(&rows[0], 600, rewards);
        assert!(chunks >= 50, "{chunks} chunks");
        assert!(attempts <= 12, "{attempts} attempts for {chunks} chunks");
    }
}
