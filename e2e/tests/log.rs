//! The log as a store will use it: add records in several writes, read them
//! back, lose the end of the file in the middle of the last record, as a
//! crash does, read all but the last, add more and read everything. The same
//! with `u64` keys, with text keys and with floating-point keys.

use std::fs::{self, OpenOptions};

use pli_engine::{read_log, FloatKey, Key, LogRecord, LogWriter};

/// The record with this sequence number: every fifth one is a delete. Its
/// key is the one `key_of` makes of a number from 0 to 49.
fn record<K: Key>(sequence: u64, key_of: fn(u64) -> K) -> LogRecord<K> {
    let number = (sequence * 37) % 50;
    let key = key_of(number);
    if sequence % 5 == 0 {
        LogRecord::Delete { key, sequence }
    } else {
        LogRecord::Put {
            key,
            sequence,
            value: format!("value {sequence} of key {number}").into_bytes(),
        }
    }
}

/// The scenario, for keys of the type `K`.
fn a_log_is_written_cut_in_its_last_record_read_and_written_again<K: Key>(key_of: fn(u64) -> K) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("log");
    let records: Vec<LogRecord<K>> = (1..=100).map(|n| record(n, key_of)).collect();

    // Several writes: some of one record, some of many records together,
    // each forced to disk.
    let mut writer = LogWriter::<K>::open(&path).expect("the log is created");
    for batch in records.chunks(7) {
        writer.append(batch).expect("the records are added");
        writer.sync().expect("the log is forced to disk");
    }
    drop(writer);

    // The file is of version 2 and names its key type.
    let bytes = fs::read(&path).expect("the log is there");
    assert_eq!(bytes[8..12], 2u32.to_le_bytes());
    assert_eq!(bytes[12], K::TYPE.tag());

    let contents = read_log::<K>(&path).expect("the log is read");
    assert_eq!(contents.records, records);
    assert!(!contents.damaged_end);
    let whole_len = fs::metadata(&path).expect("the log is there").len();
    assert_eq!(contents.good_len, whole_len);

    // A crash in the middle of the last write: the file ends inside the
    // last record.
    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the log is there");
    file.set_len(whole_len - 9).expect("the log is cut");
    drop(file);

    let contents = read_log::<K>(&path).expect("a cut log is read");
    assert_eq!(contents.records, records[..99]);
    assert!(contents.damaged_end);
    assert!(contents.good_len < whole_len - 9);

    // The store goes on: it opens the log and adds more.
    let more: Vec<LogRecord<K>> = (100..=120).map(|n| record(n, key_of)).collect();
    let mut writer = LogWriter::<K>::open(&path).expect("the log is opened");
    writer.append(&more[..1]).expect("the record is added");
    writer.append(&more[1..]).expect("the records are added");
    writer.sync().expect("the log is forced to disk");
    drop(writer);

    let contents = read_log::<K>(&path).expect("the log is read");
    let mut expected = records[..99].to_vec();
    expected.extend_from_slice(&more);
    assert_eq!(contents.records, expected);
    assert!(!contents.damaged_end);
    let len = fs::metadata(&path).expect("the log is there").len();
    assert_eq!(contents.good_len, len);
}

#[test]
fn a_log_of_u64_keys_is_written_cut_in_its_last_record_read_and_written_again() {
    a_log_is_written_cut_in_its_last_record_read_and_written_again::<u64>(|number| number);
}

/// Text keys of different lengths, one with no bytes, some not ASCII.
#[test]
fn a_log_of_text_keys_is_written_cut_in_its_last_record_read_and_written_again() {
    a_log_is_written_cut_in_its_last_record_read_and_written_again::<String>(|number| {
        match number % 3 {
            0 => "k".repeat(number as usize),
            1 => format!("schlüssel {number}"),
            _ => format!("鍵 {number}"),
        }
    });
}

/// Floating-point keys, negative ones and fractions among them.
#[test]
fn a_log_of_float_keys_is_written_cut_in_its_last_record_read_and_written_again() {
    a_log_is_written_cut_in_its_last_record_read_and_written_again::<FloatKey>(|number| {
        FloatKey::new((number as f64 - 25.0) / 8.0).expect("a number")
    });
}
