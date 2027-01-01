//! Checking a store's folder for damage, without opening the store.
//!
//! [`check`] reads every file of a store, the bucket files, the list of the
//! store's state and the log, and returns what is wrong with them as a list
//! of [`Problem`]s. It only reads: nothing in the folder is created, changed
//! or removed.

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;

use pli_engine::{
    read_bucket_file, read_log, BucketFileError, BucketId, Interval, LogError, LogRecord,
};

use crate::store::{
    bucket_file_name, bucket_id_of, holds_store, lock_folder_unchanged, LOG_FILE_NAME,
};
use crate::store_list::{self, read_store_list, StoreList};
use crate::{Error, StoreListError};

/// One thing [`check`] found wrong in a store's folder. `file` is the name
/// of the file in the folder, `bucket-000001` for example. Printed, a
/// problem is one line that starts with the name of the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Problem {
    /// The checksum of the file does not match its content.
    ChecksumMismatch {
        /// The name of the file.
        file: String,
    },
    /// The file is cut short: it ends before it is complete.
    CutShort {
        /// The name of the file.
        file: String,
    },
    /// The list of the store's state names this bucket file, and it is not
    /// in the folder.
    MissingBucketFile {
        /// The name of the file.
        file: String,
    },
    /// The bucket file holds a key outside the key range the list gives for
    /// the file. One problem is reported for a file: `key` is the first
    /// such key in it.
    KeyOutsideRange {
        /// The name of the file.
        file: String,
        /// The first key of the file that is outside the range.
        key: u64,
        /// The key range the list gives for the file.
        range: Interval,
    },
    /// The log ends with a record that is damaged or half-written, as a
    /// crash in the middle of a write leaves it. That write was never
    /// confirmed, and the next open of the store cuts the part off.
    DamagedLogEnd {
        /// The name of the file.
        file: String,
        /// How many bytes of the log are good: its header and the complete
        /// records.
        good_bytes: u64,
    },
    /// The folder holds bucket files and no list of them, and the log does
    /// not hold their entries: there is no log, or a bucket file has an
    /// entry that is not in it. A store that stopped before its first save
    /// point has no list either, but every entry of its bucket files is in
    /// its log, and that is no problem.
    MissingList,
    /// The file cannot be used for another reason: it is not a file of its
    /// kind, it has an unknown version, its content does not describe a
    /// store, or it cannot be read at all.
    Unusable {
        /// The name of the file.
        file: String,
        /// What is wrong, as a sentence part.
        reason: String,
    },
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Problem::ChecksumMismatch { file } => {
                write!(
                    f,
                    "{file}: the checksum does not match: the file is damaged"
                )
            }
            Problem::CutShort { file } => write!(f, "{file}: the file is cut short"),
            Problem::MissingBucketFile { file } => write!(
                f,
                "{file}: the list of the store's state names this bucket file, and it is missing"
            ),
            Problem::KeyOutsideRange { file, key, range } => write!(
                f,
                "{file}: the key {key} is outside the range {} to {} that the list of the \
                 store's state gives for this bucket file",
                range.low(),
                range.high()
            ),
            Problem::DamagedLogEnd { file, good_bytes } => write!(
                f,
                "{file}: the log is cut short or damaged after its first {good_bytes} bytes"
            ),
            Problem::MissingList => write!(
                f,
                "{}: the list of the store's state is missing, and the log does not hold \
                 the entries of the bucket files",
                store_list::FILE_NAME
            ),
            Problem::Unusable { file, reason } => write!(f, "{file}: {reason}"),
        }
    }
}

/// Checks the store in `folder` for damage and returns every problem it
/// finds. An empty list says that the store is sound.
///
/// It reads the list of the store's state, every bucket file and the log:
///
/// - the list: whether it is complete, its checksum matches and its content
///   describes a store;
/// - every bucket file the list names: whether it is there, it is complete
///   and its checksum matches, and whether every key in it is in the key
///   range the list gives for it;
/// - every other bucket file in the folder, which a store wrote after its
///   last save point: whether it is complete and its checksum matches;
/// - the log: whether it is a log, and whether it ends with a damaged or
///   half-written record.
///
/// A folder with bucket files and no list is a problem too, unless the log
/// holds every entry of these bucket files, as it does in a store that
/// stopped before its first save point. Temporary files and files that are not the store's are left alone.
///
/// Nothing in the folder is changed: the store is not opened, the log is
/// not cut, no file is removed, and the file `lock` is not created.
///
/// The check takes the lock on the folder while it reads, when the file
/// `lock` is there. So these are errors, and not problems of the store: a
/// store is open on the folder ([`Error::InUse`]); the folder is missing or
/// holds no store ([`Error::NoStore`]); the folder itself cannot be read
/// ([`Error::Io`]).
pub fn check(folder: impl AsRef<Path>) -> Result<Vec<Problem>, Error> {
    let folder = folder.as_ref();
    if !holds_store(folder)? {
        return Err(Error::NoStore);
    }
    // Held until the check is done: a store that writes would be reported
    // as damaged.
    let _lock = lock_folder_unchanged(folder)?;
    let mut problems = Vec::new();

    let list = match read_store_list::<u64>(folder) {
        Ok(list) => list,
        Err(error) => {
            problems.push(list_problem(error));
            None
        }
    };
    let named: &[(BucketId, Interval)] = list
        .as_ref()
        .map_or(&[], |list: &StoreList| list.buckets.as_slice());
    for &(id, range) in named {
        let file = bucket_file_name(id);
        if !folder.join(&file).is_file() {
            problems.push(Problem::MissingBucketFile { file });
            continue;
        }
        match read_bucket_file(folder.join(&file)) {
            Ok(bucket) => {
                let outside = bucket
                    .entries()
                    .iter()
                    .find(|entry| !range.contains(entry.key()));
                if let Some(entry) = outside {
                    let key = *entry.key();
                    problems.push(Problem::KeyOutsideRange { file, key, range });
                }
            }
            Err(error) => problems.push(bucket_file_problem(file, error)),
        }
    }

    // The bucket files the list does not name, in the order of their names.
    let mut unnamed = Vec::new();
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_unnamed = bucket_id_of(name)
            .is_some_and(|id| named.binary_search_by_key(&id.0, |&(id, _)| id.0).is_err());
        if is_unnamed && entry.file_type()?.is_file() {
            unnamed.push(name.to_string());
        }
    }
    unnamed.sort();
    // The entries of the bucket files the list does not name, as pairs of
    // key and sequence number.
    let mut unnamed_entries = Vec::new();
    for file in unnamed {
        match read_bucket_file(folder.join(&file)) {
            Ok(bucket) => unnamed_entries.extend(
                bucket
                    .entries()
                    .iter()
                    .map(|entry| (*entry.key(), entry.sequence())),
            ),
            Err(error) => problems.push(bucket_file_problem(file, error)),
        }
    }

    let file = LOG_FILE_NAME.to_string();
    // The entries the log holds, as pairs of key and sequence number, or
    // `None` for a log that cannot be used, which is a problem by itself.
    let logged: Option<HashSet<(u64, u64)>> = match read_log::<u64>(folder.join(LOG_FILE_NAME)) {
        Ok(contents) => {
            if contents.damaged_end {
                problems.push(Problem::DamagedLogEnd {
                    file,
                    good_bytes: contents.good_len,
                });
            }
            Some(contents.records.iter().map(key_and_sequence).collect())
        }
        // A store that was closed before the store had a log has none.
        Err(LogError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Some(HashSet::new()),
        Err(error) => {
            problems.push(Problem::Unusable {
                file,
                reason: error.to_string(),
            });
            None
        }
    };

    // With no list, the folder is a store that stopped before its first
    // save point, and every entry of its bucket files is in the log. An
    // entry that is not there was named by a list that is gone: the next
    // open of the store would remove the bucket file and lose the entry.
    let has_list = folder.join(store_list::FILE_NAME).exists();
    if let (false, Some(logged)) = (has_list, logged) {
        if unnamed_entries.iter().any(|entry| !logged.contains(entry)) {
            problems.push(Problem::MissingList);
        }
    }
    Ok(problems)
}

/// The key and the sequence number of a record of the log.
fn key_and_sequence(record: &LogRecord) -> (u64, u64) {
    match *record {
        LogRecord::Put { key, sequence, .. } | LogRecord::Delete { key, sequence } => {
            (key, sequence)
        }
    }
}

/// The problem of a list that could not be read.
fn list_problem(error: Error) -> Problem {
    let file = store_list::FILE_NAME.to_string();
    match error {
        Error::StoreList(StoreListError::ChecksumMismatch) => Problem::ChecksumMismatch { file },
        Error::StoreList(StoreListError::Truncated) => Problem::CutShort { file },
        Error::StoreList(error) => Problem::Unusable {
            file,
            reason: error.to_string(),
        },
        error => Problem::Unusable {
            file,
            reason: error.to_string(),
        },
    }
}

/// The problem of a bucket file that could not be read.
fn bucket_file_problem(file: String, error: BucketFileError) -> Problem {
    match error {
        BucketFileError::ChecksumMismatch => Problem::ChecksumMismatch { file },
        BucketFileError::Truncated => Problem::CutShort { file },
        error => Problem::Unusable {
            file,
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, Store};
    use pli_engine::{write_bucket_file, Bucket};
    use std::collections::BTreeMap;

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    /// A closed store with the keys 10, 20, 30 and 40: `bucket-000001` holds
    /// 10 and 20, and `bucket-000002` holds 30 and 40.
    fn closed_store(folder: &tempfile::TempDir) {
        let options = Options {
            bucket_capacity: 2,
            max_open_buckets: 1,
            ..Options::default()
        };
        let store = Store::<u64>::open_with(folder.path(), options).expect("open the store");
        for key in [10, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");
    }

    /// The name and the bytes of every file in the folder.
    fn contents(folder: &tempfile::TempDir) -> BTreeMap<String, Vec<u8>> {
        fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry"))
            .map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                (name, fs::read(entry.path()).expect("read a file"))
            })
            .collect()
    }

    /// Changes the bytes of a file of the folder.
    fn change(folder: &tempfile::TempDir, name: &str, change: impl FnOnce(&mut Vec<u8>)) {
        let path = folder.path().join(name);
        let mut bytes = fs::read(&path).expect("read the file");
        change(&mut bytes);
        fs::write(&path, bytes).expect("write the file");
    }

    fn problems(folder: &tempfile::TempDir) -> Vec<Problem> {
        check(folder.path()).expect("check the folder")
    }

    fn name(file: &str) -> String {
        file.to_string()
    }

    #[test]
    fn a_closed_store_is_sound_and_the_check_changes_nothing() {
        let folder = folder();
        closed_store(&folder);
        let before = contents(&folder);
        assert_eq!(problems(&folder), []);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_dropped_store_is_sound_and_the_check_changes_nothing() {
        let folder = folder();
        let options = Options {
            bucket_capacity: 2,
            ..Options::default()
        };
        let store = Store::<u64>::open_with(folder.path(), options).expect("open the store");
        for key in 1..=5 {
            store.put(key, b"value").expect("put");
        }
        drop(store);
        let before = contents(&folder);
        // Bucket files that no list names, and a log with records.
        assert!(before.contains_key("bucket-000001"));
        assert!(!before.contains_key("store-list"));
        assert_eq!(problems(&folder), []);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_missing_folder_and_a_folder_with_no_store_are_errors_and_nothing_is_created() {
        let folder = folder();
        let missing = folder.path().join("none");
        assert!(matches!(check(&missing), Err(Error::NoStore)));
        assert!(!missing.exists());
        assert!(matches!(check(folder.path()), Err(Error::NoStore)));
        assert!(contents(&folder).is_empty());
    }

    #[test]
    fn a_store_that_is_open_is_in_use() {
        let folder = folder();
        let store = Store::<u64>::open(folder.path()).expect("open the store");
        assert!(matches!(check(folder.path()), Err(Error::InUse)));
        store.close().expect("close");
        assert_eq!(problems(&folder), []);
        // The check has released the lock.
        Store::<u64>::open(folder.path()).expect("open after the check");
    }

    #[test]
    fn a_store_with_no_lock_file_is_checked_and_gets_none() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join("lock")).expect("remove the lock file");
        assert_eq!(problems(&folder), []);
        assert!(!folder.path().join("lock").exists());
    }

    #[test]
    fn a_changed_byte_in_a_bucket_file_is_a_checksum_that_does_not_match() {
        let folder = folder();
        closed_store(&folder);
        change(&folder, "bucket-000002", |bytes| {
            let last_value_byte = bytes.len() - 5;
            bytes[last_value_byte] ^= 0x01;
        });
        let before = contents(&folder);
        assert_eq!(
            problems(&folder),
            [Problem::ChecksumMismatch {
                file: name("bucket-000002")
            }]
        );
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_bucket_file_that_is_cut_short_is_reported() {
        let folder = folder();
        closed_store(&folder);
        change(&folder, "bucket-000001", |bytes| bytes.truncate(30));
        assert_eq!(
            problems(&folder),
            [Problem::CutShort {
                file: name("bucket-000001")
            }]
        );
    }

    #[test]
    fn a_bucket_file_that_is_not_one_is_reported_with_the_reason() {
        let folder = folder();
        closed_store(&folder);
        fs::write(folder.path().join("bucket-000001"), b"not a bucket file").expect("overwrite");
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("bucket-000001"),
                reason: name("the file is not a bucket file"),
            }]
        );
    }

    #[test]
    fn a_bucket_file_the_list_names_that_is_missing_is_reported() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove");
        assert_eq!(
            problems(&folder),
            [Problem::MissingBucketFile {
                file: name("bucket-000001")
            }]
        );
    }

    #[test]
    fn a_bucket_file_of_another_key_type_cannot_be_used_and_is_named() {
        let folder = folder();
        closed_store(&folder);
        // A sound bucket file of text keys under the name of the second,
        // which the list names, and one more the list does not name.
        let mut bucket = Bucket::new(1);
        bucket.insert("ten".to_string(), 1, b"value").expect("room");
        let path = folder.path().join("bucket-000002");
        fs::remove_file(&path).expect("remove");
        write_bucket_file(&path, &bucket).expect("write the bucket file");
        write_bucket_file(folder.path().join("bucket-000009"), &bucket)
            .expect("write the bucket file");
        let reason = "the bucket file holds keys of the type text, \
                      and keys of the type u64 were expected";
        assert_eq!(
            problems(&folder),
            [
                Problem::Unusable {
                    file: name("bucket-000002"),
                    reason: name(reason),
                },
                Problem::Unusable {
                    file: name("bucket-000009"),
                    reason: name(reason),
                },
            ]
        );
        assert_eq!(
            problems(&folder)[0].to_string(),
            format!("bucket-000002: {reason}")
        );
    }

    #[test]
    fn a_bucket_file_of_an_unknown_key_type_cannot_be_used_and_is_named() {
        let folder = folder();
        closed_store(&folder);
        // The byte after the format version is the key type.
        change(&folder, "bucket-000001", |bytes| bytes[12] = 9);
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("bucket-000001"),
                reason: name("the bucket file has the unknown key type 9"),
            }]
        );
    }

    #[test]
    fn a_key_outside_the_range_of_the_list_is_reported_once_for_a_file() {
        let folder = folder();
        closed_store(&folder);
        // A sound bucket file with other keys under the name of the first.
        let path = folder.path().join("bucket-000001");
        fs::remove_file(&path).expect("remove");
        let mut bucket = Bucket::<u64>::new(3);
        bucket.insert(15, 1, b"inside").expect("insert");
        bucket.insert(21, 2, b"above").expect("insert");
        bucket.insert(9, 3, b"below").expect("insert");
        write_bucket_file(&path, &bucket).expect("write the bucket file");
        assert_eq!(
            problems(&folder),
            [Problem::KeyOutsideRange {
                file: name("bucket-000001"),
                key: 21,
                range: Interval::new(10, 20).expect("a range"),
            }]
        );
    }

    #[test]
    fn a_damaged_list_is_reported_and_the_bucket_files_are_still_read() {
        let folder = folder();
        closed_store(&folder);
        change(&folder, "store-list", |bytes| bytes[20] ^= 0x01);
        change(&folder, "bucket-000002", |bytes| bytes.truncate(30));
        assert_eq!(
            problems(&folder),
            [
                Problem::ChecksumMismatch {
                    file: name("store-list")
                },
                Problem::CutShort {
                    file: name("bucket-000002")
                },
            ]
        );
    }

    #[test]
    fn a_list_that_is_cut_short_and_one_that_is_not_a_list_are_reported() {
        let folder = folder();
        closed_store(&folder);
        change(&folder, "store-list", |bytes| bytes.truncate(40));
        assert_eq!(
            problems(&folder),
            [Problem::CutShort {
                file: name("store-list")
            }]
        );
        fs::write(folder.path().join("store-list"), b"something else").expect("overwrite");
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("store-list"),
                reason: name("the file is not a store list"),
            }]
        );
    }

    #[test]
    fn a_log_with_a_half_written_end_is_reported_with_its_good_bytes() {
        let folder = folder();
        let store = Store::<u64>::open(folder.path()).expect("open the store");
        store.put(1, b"one").expect("put");
        let good = fs::metadata(folder.path().join("store-log"))
            .expect("the log")
            .len();
        store.put(2, b"two").expect("put");
        drop(store);
        change(&folder, "store-log", |bytes| {
            bytes.truncate(bytes.len() - 2)
        });
        let before = contents(&folder);
        assert_eq!(
            problems(&folder),
            [Problem::DamagedLogEnd {
                file: name("store-log"),
                good_bytes: good,
            }]
        );
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_log_that_is_not_a_log_is_reported_and_a_store_with_no_log_is_sound() {
        let folder = folder();
        closed_store(&folder);
        fs::write(folder.path().join("store-log"), b"not a log at all").expect("overwrite");
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("store-log"),
                reason: name("the file is not a log file"),
            }]
        );
        fs::remove_file(folder.path().join("store-log")).expect("remove the log");
        assert_eq!(problems(&folder), []);
    }

    #[test]
    fn bucket_files_with_neither_a_list_nor_a_log_are_reported() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join("store-list")).expect("remove the list");
        fs::remove_file(folder.path().join("store-log")).expect("remove the log");
        assert_eq!(problems(&folder), [Problem::MissingList]);
    }

    #[test]
    fn a_closed_store_with_no_list_is_reported_and_the_check_changes_nothing() {
        let folder = folder();
        closed_store(&folder);
        // The log of a closed store is there, and holds no record.
        fs::remove_file(folder.path().join("store-list")).expect("remove the list");
        let before = contents(&folder);
        assert!(before.contains_key("store-log"));
        assert_eq!(problems(&folder), [Problem::MissingList]);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_bucket_file_with_an_entry_that_is_not_in_the_log_is_reported_with_no_list() {
        let folder = folder();
        let options = Options {
            bucket_capacity: 2,
            ..Options::default()
        };
        let store = Store::<u64>::open_with(folder.path(), options).expect("open the store");
        for key in 1..=5 {
            store.put(key, b"value").expect("put");
        }
        store.delete(3).expect("delete");
        drop(store);
        // No save point yet: every entry of a bucket file is in the log.
        assert_eq!(problems(&folder), []);
        // One more bucket file, with an entry the log does not hold.
        let mut bucket = Bucket::<u64>::new(2);
        bucket.insert(77, 99, b"lost").expect("insert");
        write_bucket_file(folder.path().join("bucket-000009"), &bucket)
            .expect("write the bucket file");
        assert_eq!(problems(&folder), [Problem::MissingList]);
    }

    #[test]
    fn every_problem_is_reported_and_temporary_files_are_left_alone() {
        let folder = folder();
        closed_store(&folder);
        fs::write(folder.path().join("bucket-000009.tmp"), b"half").expect("write");
        fs::write(folder.path().join("notes.txt"), b"not the store's").expect("write");
        assert_eq!(problems(&folder), []);
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove");
        change(&folder, "bucket-000002", |bytes| bytes[25] ^= 0x80);
        // A bucket file the list does not name is read too.
        fs::write(folder.path().join("bucket-000007"), b"PLIBUCKT").expect("write");
        assert_eq!(
            problems(&folder),
            [
                Problem::MissingBucketFile {
                    file: name("bucket-000001")
                },
                Problem::ChecksumMismatch {
                    file: name("bucket-000002")
                },
                Problem::CutShort {
                    file: name("bucket-000007")
                },
            ]
        );
    }

    #[test]
    fn a_problem_is_printed_as_one_line_that_starts_with_the_file() {
        let range = Interval::new(10, 20).expect("a range");
        let all = [
            Problem::ChecksumMismatch { file: name("f") },
            Problem::CutShort { file: name("f") },
            Problem::MissingBucketFile { file: name("f") },
            Problem::KeyOutsideRange {
                file: name("f"),
                key: 21,
                range,
            },
            Problem::DamagedLogEnd {
                file: name("f"),
                good_bytes: 12,
            },
            Problem::Unusable {
                file: name("f"),
                reason: name("why"),
            },
        ];
        for problem in all {
            let line = problem.to_string();
            assert!(line.starts_with("f: "), "{line}");
            assert!(!line.contains('\n'), "{line}");
        }
        assert!(Problem::MissingList.to_string().starts_with("store-list: "));
        let outside = Problem::KeyOutsideRange {
            file: name("bucket-000001"),
            key: 21,
            range,
        };
        assert!(outside.to_string().contains("the key 21"));
        assert!(outside.to_string().contains("10 to 20"));
    }
}
