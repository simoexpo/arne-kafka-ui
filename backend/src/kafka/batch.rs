use super::error::ReadError;
use crate::message::fetch::RawRecord;
use bytes::Buf;
use bytes::Bytes;
use kafka_protocol::records::{RecordBatchDecoder, TimestampType};
use std::collections::HashSet;

const BATCH_HEADER_LEN: usize = 61;
const LOG_APPEND_TIME: i16 = 1 << 3;

struct BatchHeader {
    attributes: i16,
    max_timestamp: i64,
}

/// The headers of every WHOLE batch in `buf`, and how many bytes they span.
/// A fetch response is sliced by bytes, so its last batch is usually cut;
/// that one belongs to the next fetch, which starts at its first offset.
fn whole_batches(mut buf: Bytes) -> (Vec<BatchHeader>, usize) {
    let mut out = Vec::new();
    let mut spanned = 0;
    while buf.len() >= BATCH_HEADER_LEN {
        let length = (&buf[8..12]).get_i32().max(0) as usize + 12;
        if length > buf.len() {
            break;
        }
        out.push(BatchHeader {
            attributes: (&buf[21..23]).get_i16(),
            max_timestamp: (&buf[35..43]).get_i64(),
        });
        buf.advance(length);
        spanned += length;
    }
    (out, spanned)
}

pub fn decode_records(
    records: Bytes,
    from_offset: i64,
    aborted: &[(i64, i64)],
) -> Result<Vec<RawRecord>, ReadError> {
    let (headers, whole_len) = whole_batches(records.clone());
    let mut buf = records.slice(..whole_len);
    let sets = RecordBatchDecoder::decode_all(&mut buf)
        .map_err(|e| ReadError::Decode(format!("record batch: {e}")))?;
    if sets.len() != headers.len() {
        return Err(ReadError::Decode(format!(
            "record batch framing: {} headers for {} batches",
            headers.len(),
            sets.len()
        )));
    }

    let mut pending_aborts: Vec<(i64, i64)> = aborted.to_vec();
    let mut aborting: HashSet<i64> = HashSet::new();
    let mut out = Vec::new();
    for (set, header) in sets.iter().zip(&headers) {
        let log_append = header.attributes & LOG_APPEND_TIME != 0;
        for record in &set.records {
            if record.transactional {
                let started = pending_aborts
                    .iter()
                    .position(|&(pid, first)| pid == record.producer_id && record.offset >= first);
                if let Some(i) = started {
                    pending_aborts.swap_remove(i);
                    aborting.insert(record.producer_id);
                }
            }
            if record.control {
                aborting.remove(&record.producer_id);
                continue;
            }
            if record.transactional && aborting.contains(&record.producer_id) {
                continue;
            }
            if record.offset < from_offset {
                continue;
            }
            let timestamp_ms = if log_append || record.timestamp_type == TimestampType::LogAppend {
                header.max_timestamp
            } else {
                record.timestamp
            };
            out.push(RawRecord {
                partition: 0,
                offset: record.offset,
                timestamp_ms: Some(timestamp_ms),
                key: record.key.as_ref().map(|b| b.to_vec()),
                value: record.value.as_ref().map(|b| b.to_vec()),
                headers: record
                    .headers
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.to_string(),
                            v.as_ref().map(|b| b.to_vec()).unwrap_or_default(),
                        )
                    })
                    .collect(),
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};

    type TestRecord = (
        i64,
        Option<Vec<u8>>,
        Option<Vec<u8>>,
        Vec<(String, Vec<u8>)>,
    );

    struct TestBatch {
        base_offset: i64,
        producer_id: i64,
        transactional: bool,
        control: bool,
        log_append_time: Option<i64>,
        records: Vec<TestRecord>,
    }

    fn varint(buf: &mut BytesMut, v: i64) {
        let mut z = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let byte = (z & 0x7f) as u8;
            z >>= 7;
            if z == 0 {
                buf.put_u8(byte);
                break;
            }
            buf.put_u8(byte | 0x80);
        }
    }

    fn bytes_field(buf: &mut BytesMut, v: &Option<Vec<u8>>) {
        match v {
            None => varint(buf, -1),
            Some(b) => {
                varint(buf, b.len() as i64);
                buf.put_slice(b);
            }
        }
    }

    impl TestBatch {
        fn encode(&self) -> Bytes {
            let first_ts = self.records.first().map(|r| r.0).unwrap_or(0);
            let max_ts = self
                .log_append_time
                .unwrap_or_else(|| self.records.iter().map(|r| r.0).max().unwrap_or(0));
            let mut body = BytesMut::new();
            for (i, (ts, key, value, headers)) in self.records.iter().enumerate() {
                let mut rec = BytesMut::new();
                rec.put_i8(0);
                varint(&mut rec, ts - first_ts);
                varint(&mut rec, i as i64);
                bytes_field(&mut rec, key);
                bytes_field(&mut rec, value);
                varint(&mut rec, headers.len() as i64);
                for (k, v) in headers {
                    varint(&mut rec, k.len() as i64);
                    rec.put_slice(k.as_bytes());
                    varint(&mut rec, v.len() as i64);
                    rec.put_slice(v);
                }
                varint(&mut body, rec.len() as i64);
                body.put_slice(&rec);
            }
            let mut attributes: i16 = 0;
            if self.log_append_time.is_some() {
                attributes |= 1 << 3;
            }
            if self.transactional {
                attributes |= 1 << 4;
            }
            if self.control {
                attributes |= 1 << 5;
            }
            let mut after_crc = BytesMut::new();
            after_crc.put_i16(attributes);
            after_crc.put_i32(self.records.len() as i32 - 1);
            after_crc.put_i64(first_ts);
            after_crc.put_i64(max_ts);
            after_crc.put_i64(self.producer_id);
            after_crc.put_i16(0);
            after_crc.put_i32(0);
            after_crc.put_i32(self.records.len() as i32);
            after_crc.put_slice(&body);
            let crc = crc32c::crc32c(&after_crc);
            let mut out = BytesMut::new();
            out.put_i64(self.base_offset);
            out.put_i32((4 + 1 + 4 + after_crc.len()) as i32);
            out.put_i32(0);
            out.put_i8(2);
            out.put_u32(crc);
            out.put_slice(&after_crc);
            out.freeze()
        }
    }

    fn plain(base_offset: i64, values: &[&str]) -> TestBatch {
        TestBatch {
            base_offset,
            producer_id: -1,
            transactional: false,
            control: false,
            log_append_time: None,
            records: values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    (
                        1_000 + i as i64,
                        Some(b"k".to_vec()),
                        Some(v.as_bytes().to_vec()),
                        vec![],
                    )
                })
                .collect(),
        }
    }

    fn marker(base_offset: i64, producer_id: i64, kind: i16) -> TestBatch {
        let mut key = 0i16.to_be_bytes().to_vec();
        key.extend_from_slice(&kind.to_be_bytes());
        TestBatch {
            base_offset,
            producer_id,
            transactional: true,
            control: true,
            log_append_time: None,
            records: vec![(1_000, Some(key), Some(vec![]), vec![])],
        }
    }

    fn concat(batches: &[TestBatch]) -> Bytes {
        let mut out = BytesMut::new();
        for b in batches {
            out.put_slice(&b.encode());
        }
        out.freeze()
    }

    fn offsets(recs: &[RawRecord]) -> Vec<i64> {
        recs.iter().map(|r| r.offset).collect()
    }

    #[test]
    fn records_below_the_requested_offset_are_dropped() {
        let recs = decode_records(concat(&[plain(10, &["a", "b", "c"])]), 12, &[]).unwrap();
        assert_eq!(offsets(&recs), vec![12]);
        assert_eq!(recs[0].value.as_deref(), Some(b"c".as_slice()));
    }

    #[test]
    fn records_keep_batch_order_across_batches() {
        let recs =
            decode_records(concat(&[plain(0, &["a", "b"]), plain(2, &["c"])]), 0, &[]).unwrap();
        assert_eq!(offsets(&recs), vec![0, 1, 2]);
    }

    #[test]
    fn aborted_transaction_records_are_dropped_until_the_producers_marker() {
        let mut aborted = plain(0, &["x", "y"]);
        aborted.producer_id = 7;
        aborted.transactional = true;
        let mut committed = plain(3, &["z"]);
        committed.producer_id = 7;
        committed.transactional = true;
        let recs =
            decode_records(concat(&[aborted, marker(2, 7, 0), committed]), 0, &[(7, 0)]).unwrap();
        assert_eq!(offsets(&recs), vec![3]);
    }

    #[test]
    fn a_window_starting_at_the_abort_marker_still_shows_the_producers_next_commit() {
        let mut committed = plain(3, &["z"]);
        committed.producer_id = 7;
        committed.transactional = true;
        let recs = decode_records(concat(&[marker(2, 7, 0), committed]), 2, &[(7, 0)]).unwrap();
        assert_eq!(offsets(&recs), vec![3]);
    }

    #[test]
    fn a_batch_cut_by_the_byte_limit_is_left_for_the_next_fetch_not_an_error() {
        let whole = concat(&[plain(0, &["a", "b"]), plain(2, &["c", "d"])]);
        let first_len = plain(0, &["a", "b"]).encode().len();
        let cut = whole.slice(..first_len + 20);
        let recs = decode_records(cut, 0, &[]).unwrap();
        assert_eq!(offsets(&recs), vec![0, 1]);
    }

    #[test]
    fn a_cut_that_lands_inside_the_batch_header_yields_the_whole_batches_before_it() {
        let whole = concat(&[plain(0, &["a"]), plain(1, &["b"])]);
        let first_len = plain(0, &["a"]).encode().len();
        let cut = whole.slice(..first_len + 5);
        let recs = decode_records(cut, 0, &[]).unwrap();
        assert_eq!(offsets(&recs), vec![0]);
    }

    #[test]
    fn an_abort_for_another_producer_does_not_touch_this_one() {
        let mut mine = plain(0, &["x"]);
        mine.producer_id = 7;
        mine.transactional = true;
        let recs = decode_records(concat(&[mine]), 0, &[(8, 0)]).unwrap();
        assert_eq!(recs.len(), 1);
    }

    #[test]
    fn control_records_are_never_delivered() {
        let recs =
            decode_records(concat(&[marker(5, 7, 1), plain(6, &["after"])]), 0, &[]).unwrap();
        assert_eq!(offsets(&recs), vec![6]);
    }

    #[test]
    fn log_append_time_batches_report_the_append_time() {
        let mut b = plain(0, &["a", "b"]);
        b.log_append_time = Some(555_555);
        let recs = decode_records(concat(&[b]), 0, &[]).unwrap();
        assert!(recs.iter().all(|r| r.timestamp_ms == Some(555_555)));
    }

    #[test]
    fn create_time_batches_report_each_records_own_timestamp() {
        let recs = decode_records(concat(&[plain(0, &["a", "b"])]), 0, &[]).unwrap();
        assert_eq!(
            recs.iter().map(|r| r.timestamp_ms).collect::<Vec<_>>(),
            vec![Some(1_000), Some(1_001)]
        );
    }

    #[test]
    fn null_key_null_value_and_headers_survive() {
        let b = TestBatch {
            base_offset: 0,
            producer_id: -1,
            transactional: false,
            control: false,
            log_append_time: None,
            records: vec![(
                1,
                None,
                None,
                vec![("h".into(), b"v".to_vec()), ("g".into(), vec![])],
            )],
        };
        let recs = decode_records(concat(&[b]), 0, &[]).unwrap();
        assert_eq!(recs[0].key, None);
        assert_eq!(recs[0].value, None);
        assert_eq!(
            recs[0].headers,
            vec![("h".to_string(), b"v".to_vec()), ("g".to_string(), vec![])]
        );
    }

    #[test]
    fn a_duplicate_header_key_keeps_the_last_value_documented_limitation() {
        let b = TestBatch {
            base_offset: 0,
            producer_id: -1,
            transactional: false,
            control: false,
            log_append_time: None,
            records: vec![(
                1,
                None,
                None,
                vec![("h".into(), b"1".to_vec()), ("h".into(), b"2".to_vec())],
            )],
        };
        let recs = decode_records(concat(&[b]), 0, &[]).unwrap();
        assert_eq!(recs[0].headers, vec![("h".to_string(), b"2".to_vec())]);
    }

    #[test]
    fn garbage_is_a_decode_error_not_a_panic() {
        let mut garbage = BytesMut::zeroed(BATCH_HEADER_LEN + 8);
        garbage[8..12].copy_from_slice(&((BATCH_HEADER_LEN + 8 - 12) as i32).to_be_bytes());
        assert!(matches!(
            decode_records(garbage.freeze(), 0, &[]),
            Err(ReadError::Decode(_))
        ));
    }

    #[test]
    fn a_response_shorter_than_a_batch_header_delivers_nothing_and_no_error() {
        assert!(
            decode_records(Bytes::from_static(b"\x00\x01\x02"), 0, &[])
                .unwrap()
                .is_empty()
        );
    }
}
