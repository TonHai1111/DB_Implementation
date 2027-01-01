use std::fs;

use pli_engine::{read_log, LogContents, LogError, LogRecord, LogWriter};

#[test]
fn records_are_added_to_a_log_and_read_back_and_a_damaged_end_is_left_out() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("log");

    let records: Vec<LogRecord> = vec![
        LogRecord::Put {
            key: 30,
            sequence: 1,
            value: b"thirty".to_vec(),
        },
        LogRecord::Put {
            key: 10,
            sequence: 2,
            value: Vec::new(),
        },
        LogRecord::Delete {
            key: 30,
            sequence: 3,
        },
    ];

    let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
    writer.append(&records).expect("the records are added");
    writer.sync().expect("the log is forced to disk");
    drop(writer);

    let whole = fs::read(&path).expect("the log is there");
    let contents = read_log::<u64>(&path).expect("the log is read");
    assert_eq!(
        contents,
        LogContents {
            records: records.clone(),
            damaged_end: false,
            good_len: whole.len() as u64,
        }
    );

    // A half-written end: the last record is cut short. It is left out, and
    // that is not an error.
    fs::write(&path, &whole[..whole.len() - 1]).expect("the log is cut");
    let contents = read_log::<u64>(&path).expect("a cut log is read");
    assert_eq!(contents.records, records[..2]);
    assert!(contents.damaged_end);
    assert!(contents.good_len < whole.len() as u64 - 1);

    // The writer cuts the damaged end off, and new records follow the last
    // complete one.
    let again = LogRecord::Delete {
        key: 30,
        sequence: 3,
    };
    let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
    writer
        .append(std::slice::from_ref(&again))
        .expect("the record is added");
    drop(writer);
    assert_eq!(fs::read(&path).expect("the log is there"), whole);

    // The three errors are told apart.
    let missing = read_log::<u64>(folder.path().join("missing"));
    assert!(matches!(missing, Err(LogError::Io(_))));

    let mut other = whole.clone();
    other[0] ^= 0xFF;
    fs::write(&path, &other).expect("the file is written");
    assert!(matches!(read_log::<u64>(&path), Err(LogError::BadMarker)));
    assert!(matches!(
        LogWriter::<u64>::open(&path),
        Err(LogError::BadMarker)
    ));

    let mut newer = whole.clone();
    newer[8] = 200;
    fs::write(&path, &newer).expect("the file is written");
    assert!(matches!(
        read_log::<u64>(&path),
        Err(LogError::UnknownVersion(200))
    ));
}
