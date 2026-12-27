//! The log as a store will use it: add records in several writes, read them
//! back, lose the end of the file in the middle of the last record, as a
//! crash does, read all but the last, add more and read everything.

use std::fs::{self, OpenOptions};

use pli_engine::{read_log, LogRecord, LogWriter};

/// The record with this sequence number: every fifth one is a delete.
fn record(sequence: u64) -> LogRecord {
    let key = (sequence * 37) % 50;
    if sequence % 5 == 0 {
        LogRecord::Delete { key, sequence }
    } else {
        LogRecord::Put {
            key,
            sequence,
            value: format!("value {sequence} of key {key}").into_bytes(),
        }
    }
}

#[test]
fn a_log_is_written_cut_in_its_last_record_read_and_written_again() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("log");
    let records: Vec<LogRecord> = (1..=100).map(record).collect();

    // Several writes: some of one record, some of many records together,
    // each forced to disk.
    let mut writer = LogWriter::open(&path).expect("the log is created");
    for batch in records.chunks(7) {
        writer.append(batch).expect("the records are added");
        writer.sync().expect("the log is forced to disk");
    }
    drop(writer);

    let contents = read_log(&path).expect("the log is read");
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

    let contents = read_log(&path).expect("a cut log is read");
    assert_eq!(contents.records, records[..99]);
    assert!(contents.damaged_end);
    assert!(contents.good_len < whole_len - 9);

    // The store goes on: it opens the log and adds more.
    let more: Vec<LogRecord> = (100..=120).map(record).collect();
    let mut writer = LogWriter::open(&path).expect("the log is opened");
    writer.append(&more[..1]).expect("the record is added");
    writer.append(&more[1..]).expect("the records are added");
    writer.sync().expect("the log is forced to disk");
    drop(writer);

    let contents = read_log(&path).expect("the log is read");
    let mut expected = records[..99].to_vec();
    expected.extend_from_slice(&more);
    assert_eq!(contents.records, expected);
    assert!(!contents.damaged_end);
    let len = fs::metadata(&path).expect("the log is there").len();
    assert_eq!(contents.good_len, len);
}
