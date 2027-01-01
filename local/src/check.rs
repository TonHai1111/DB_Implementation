//! Checking a store's folder for damage, without opening the store.
//!
//! [`check`] reads every file of a store, the bucket files, the list of the
//! store's state and the log, and returns what is wrong with them as a list
//! of [`Problem`]s. It only reads: nothing in the folder is created, changed
//! or removed. The store may be of any key type: [`key_type`] tells the key
//! type of the store in a folder, and the check reads every file with it.

use std::collections::BTreeSet;
use std::fmt::{self, Write as _};
use std::fs;
use std::io;
use std::path::Path;

use pli_engine::{
    read_bucket_file, read_log, BucketFileError, BucketId, FloatKey, Interval, Key, KeyType,
    LogError, LogRecord,
};

use crate::store::{
    bucket_file_name, bucket_id_of, holds_store, lock_folder_unchanged, LOG_FILE_NAME,
};
use crate::store_list::{self, read_store_list, read_store_list_key_type, StoreList};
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
    /// such key in it. The key and the two ends of the range are text, as
    /// [`Key::to_text`] gives them, so a problem is the same type for a
    /// store of any key type. A text key may hold a line break or another
    /// control character: the fields hold it as it is, and the printed line
    /// holds its escape, `\n` for a line break, so the problem stays one
    /// line.
    KeyOutsideRange {
        /// The name of the file.
        file: String,
        /// The first key of the file that is outside the range.
        key: String,
        /// The lowest key of the range the list gives for the file.
        low: String,
        /// The highest key of the range the list gives for the file.
        high: String,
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
            Problem::KeyOutsideRange {
                file,
                key,
                low,
                high,
            } => write!(
                f,
                "{file}: the key {} is outside the range {} to {} that the list of \
                 the store's state gives for this bucket file",
                OneLine(key),
                OneLine(low),
                OneLine(high)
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

/// A text printed so that it stays in the line it is printed in: a control
/// character or a line or paragraph separator is printed as its escape,
/// `\n` for a line break, and every other character as it is. A text key
/// may hold any character, and a problem is one line.
struct OneLine<'a>(&'a str);

impl fmt::Display for OneLine<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for character in self.0.chars() {
            if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
                write!(f, "{}", character.escape_default())?;
            } else {
                f.write_char(character)?;
            }
        }
        Ok(())
    }
}

/// The key type of the store in `folder`.
///
/// It is the key type the list of the store's state names, and the one the
/// log names when the folder has no list, as a store has that stopped before
/// its first save point. A list or a log from before the files named their
/// key type, a list of version 1 or 2 or a log of version 1, is one of `u64`
/// keys. The file of the list is read whole, but only its start is judged,
/// the marker, the version and the key type, and its checksum is not
/// checked, so the key type of a list that is damaged further on is still
/// told.
///
/// Nothing in the folder is changed, and the lock on the folder is not
/// taken: the key type of a store that is open is told too.
///
/// These are errors: the folder is missing or holds no store
/// ([`Error::NoStore`]), as for [`Store::open_existing`](crate::Store::open_existing);
/// the start of the list cannot be read, or the list has an unknown version
/// or key type ([`Error::StoreList`]); the folder has no list, and its log
/// is not a log or has an unknown version or key type ([`Error::Log`]); the
/// folder holds bucket files but neither a list nor a log
/// ([`Error::MissingList`]); a file cannot be read at all ([`Error::Io`]).
pub fn key_type(folder: impl AsRef<Path>) -> Result<KeyType, Error> {
    let folder = folder.as_ref();
    if !holds_store(folder)? {
        return Err(Error::NoStore);
    }
    if let Some(key_type) = read_store_list_key_type(folder)? {
        return Ok(key_type);
    }
    log_key_type(folder)?.ok_or(Error::MissingList)
}

/// The key type the log in `folder` names, or `None` when the folder has no
/// log. A log of version 1 is one of `u64` keys.
fn log_key_type(folder: &Path) -> Result<Option<KeyType>, LogError> {
    match read_log::<u64>(folder.join(LOG_FILE_NAME)) {
        Ok(_) => Ok(Some(KeyType::U64)),
        // The key type is judged before any record is read.
        Err(LogError::WrongKeyType { file, .. }) => Ok(Some(file)),
        Err(LogError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Checks the store in `folder` for damage and returns every problem it
/// finds. An empty list says that the store is sound.
///
/// The store may be of any key type. Its key type is found as [`key_type`]
/// finds it, in the list of the store's state or, with no list, in the log,
/// and every file is read as a file of that key type. When neither tells a
/// key type, because the file is missing or its start cannot be read, the
/// files are read as files of `u64` keys.
///
/// It reads the list of the store's state, every bucket file and the log:
///
/// - the list: whether it is complete, its checksum matches and its content
///   describes a store;
/// - every bucket file the list names: whether it is there, it is complete
///   and its checksum matches, whether it holds keys of the key type of the
///   store, and whether every key in it is in the key range the list gives
///   for it;
/// - every other bucket file in the folder, which a store wrote after its
///   last save point: whether it is complete, its checksum matches and it
///   holds keys of the key type of the store;
/// - the log: whether it is a log of the key type of the store, and whether
///   it ends with a damaged or half-written record.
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
    // A list or a log whose start cannot be read is reported as a problem
    // when it is read again below, as a file of the key type found here.
    let of_list = read_store_list_key_type(folder).ok().flatten();
    let key_type = of_list
        .or_else(|| log_key_type(folder).ok().flatten())
        .unwrap_or(KeyType::U64);
    match key_type {
        KeyType::U64 => check_as::<u64>(folder),
        KeyType::I64 => check_as::<i64>(folder),
        KeyType::Float => check_as::<FloatKey>(folder),
        KeyType::Text => check_as::<String>(folder),
    }
}

/// Checks the store in `folder` as a store of keys of the type `K`, while
/// the lock on the folder is held.
fn check_as<K: Key>(folder: &Path) -> Result<Vec<Problem>, Error> {
    let mut problems = Vec::new();

    let list = match read_store_list::<K>(folder) {
        Ok(list) => list,
        Err(error) => {
            problems.push(list_problem(error));
            None
        }
    };
    let named: &[(BucketId, Interval<K>)] = list
        .as_ref()
        .map_or(&[], |list: &StoreList<K>| list.buckets.as_slice());
    for (id, range) in named {
        let file = bucket_file_name(*id);
        if !folder.join(&file).is_file() {
            problems.push(Problem::MissingBucketFile { file });
            continue;
        }
        match read_bucket_file::<K>(folder.join(&file)) {
            Ok(bucket) => {
                let outside = bucket
                    .entries()
                    .iter()
                    .find(|entry| !range.contains(entry.key()));
                if let Some(entry) = outside {
                    problems.push(Problem::KeyOutsideRange {
                        file,
                        key: entry.key().to_text(),
                        low: range.low().to_text(),
                        high: range.high().to_text(),
                    });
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
            .is_some_and(|id| named.binary_search_by_key(&id.0, |(id, _)| id.0).is_err());
        if is_unnamed && entry.file_type()?.is_file() {
            unnamed.push(name.to_string());
        }
    }
    unnamed.sort();
    // The entries of the bucket files the list does not name, as pairs of
    // key and sequence number.
    let mut unnamed_entries = Vec::new();
    for file in unnamed {
        match read_bucket_file::<K>(folder.join(&file)) {
            Ok(bucket) => unnamed_entries.extend(
                bucket
                    .entries()
                    .iter()
                    .map(|entry| (entry.key().clone(), entry.sequence())),
            ),
            Err(error) => problems.push(bucket_file_problem(file, error)),
        }
    }

    let file = LOG_FILE_NAME.to_string();
    // The entries the log holds, as pairs of key and sequence number, or
    // `None` for a log that cannot be used, which is a problem by itself.
    let logged: Option<BTreeSet<(K, u64)>> = match read_log::<K>(folder.join(LOG_FILE_NAME)) {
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
        Err(LogError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            Some(BTreeSet::new())
        }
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
fn key_and_sequence<K: Key>(record: &LogRecord<K>) -> (K, u64) {
    match record {
        LogRecord::Put { key, sequence, .. } | LogRecord::Delete { key, sequence } => {
            (key.clone(), *sequence)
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
    use pli_engine::{crc32, write_bucket_file, Bucket, LogWriter};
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
                key: name("21"),
                low: name("10"),
                high: name("20"),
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
        let all = [
            Problem::ChecksumMismatch { file: name("f") },
            Problem::CutShort { file: name("f") },
            Problem::MissingBucketFile { file: name("f") },
            Problem::KeyOutsideRange {
                file: name("f"),
                key: name("21"),
                low: name("10"),
                high: name("20"),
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
            key: name("21"),
            low: name("10"),
            high: name("20"),
        };
        // The line of a store of `u64` keys, as it was before the key was
        // text.
        assert_eq!(
            outside.to_string(),
            "bucket-000001: the key 21 is outside the range 10 to 20 that the list of the \
             store's state gives for this bucket file"
        );
    }

    #[test]
    fn a_text_key_with_a_line_break_is_printed_in_one_line() {
        // A text key may hold any character. Printed as it is, a line
        // break in it would end the line of the problem, and the rest of
        // the key would read as a line of its own.
        let problem = Problem::KeyOutsideRange {
            file: name("bucket-000001"),
            key: name("a\nthe store is sound: no problem found"),
            low: name("b\r\n"),
            high: name("c\t\u{0}\u{85}\u{2028}\u{2029}d"),
        };
        let line = problem.to_string();
        assert_eq!(line.lines().count(), 1, "{line}");
        assert!(!line.contains(char::is_control), "{line}");
        assert_eq!(
            line,
            "bucket-000001: the key a\\nthe store is sound: no problem found is outside the \
             range b\\r\\n to c\\t\\u{0}\\u{85}\\u{2028}\\u{2029}d that the list of the store's \
             state gives for this bucket file"
        );
        // The fields hold the text as `Key::to_text` gives it: only the
        // printed line is escaped.
        let Problem::KeyOutsideRange { key, .. } = &problem else {
            unreachable!()
        };
        assert!(key.contains('\n'));
        // Other characters are printed as they are.
        let plain = Problem::KeyOutsideRange {
            file: name("f"),
            key: name("käse \\ \"x\""),
            low: name("-inf"),
            high: name("1.5"),
        };
        assert_eq!(
            plain.to_string(),
            "f: the key käse \\ \"x\" is outside the range -inf to 1.5 that the list of the \
             store's state gives for this bucket file"
        );
    }

    /// The key with the number `number`, of any key type: the number for a
    /// number key, and its four digits for a text key. A higher number
    /// gives a higher key.
    fn key<K: Key>(number: u32) -> K {
        K::from_text(&format!("{number:04}")).expect("a key")
    }

    /// A closed store of `K` keys with the keys 10, 20, 30 and 40, as
    /// [`closed_store`] makes one of `u64` keys.
    fn closed_store_of<K: Key>(folder: &tempfile::TempDir) {
        let options = Options {
            bucket_capacity: 2,
            max_open_buckets: 1,
            ..Options::default()
        };
        let store = Store::<K>::open_with(folder.path(), options).expect("open the store");
        for number in [10, 20, 30, 40] {
            store.put(key(number), b"value").expect("put");
        }
        store.close().expect("close");
    }

    /// Runs the check once for a store of text keys and once for one of
    /// floating-point keys.
    macro_rules! for_text_and_float {
        ($check:ident) => {
            $check::<String>();
            $check::<FloatKey>();
        };
    }

    fn a_sound_store_has_no_problem<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        let before = contents(&folder);
        assert!(before.contains_key("bucket-000002"));
        assert_eq!(problems(&folder), [], "{:?}", K::TYPE);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_closed_store_of_text_keys_and_one_of_float_keys_are_sound() {
        for_text_and_float!(a_sound_store_has_no_problem);
    }

    fn a_dropped_store_has_no_problem<K: Key>() {
        let folder = folder();
        let options = Options {
            bucket_capacity: 2,
            ..Options::default()
        };
        let store = Store::<K>::open_with(folder.path(), options).expect("open the store");
        for number in 1..=5 {
            store.put(key(number), b"value").expect("put");
        }
        drop(store);
        let before = contents(&folder);
        // Bucket files that no list names, and a log with records.
        assert!(before.contains_key("bucket-000001"));
        assert!(!before.contains_key("store-list"));
        assert_eq!(problems(&folder), [], "{:?}", K::TYPE);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_dropped_store_of_text_keys_and_one_of_float_keys_are_sound() {
        for_text_and_float!(a_dropped_store_has_no_problem);
    }

    fn a_changed_byte_is_a_checksum_mismatch<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        change(&folder, "bucket-000002", |bytes| {
            let last_value_byte = bytes.len() - 5;
            bytes[last_value_byte] ^= 0x01;
        });
        assert_eq!(
            problems(&folder),
            [Problem::ChecksumMismatch {
                file: name("bucket-000002")
            }],
            "{:?}",
            K::TYPE
        );
    }

    #[test]
    fn a_changed_byte_in_a_bucket_file_of_text_keys_or_float_keys_is_a_checksum_mismatch() {
        for_text_and_float!(a_changed_byte_is_a_checksum_mismatch);
    }

    fn a_file_cut_short_is_reported<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        change(&folder, "bucket-000001", |bytes| bytes.truncate(30));
        assert_eq!(
            problems(&folder),
            [Problem::CutShort {
                file: name("bucket-000001")
            }],
            "{:?}",
            K::TYPE
        );
    }

    #[test]
    fn a_bucket_file_of_text_keys_or_float_keys_that_is_cut_short_is_reported() {
        for_text_and_float!(a_file_cut_short_is_reported);
    }

    fn a_missing_file_is_reported<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove");
        assert_eq!(
            problems(&folder),
            [Problem::MissingBucketFile {
                file: name("bucket-000001")
            }],
            "{:?}",
            K::TYPE
        );
    }

    #[test]
    fn a_missing_bucket_file_of_a_store_of_text_keys_or_float_keys_is_reported() {
        for_text_and_float!(a_missing_file_is_reported);
    }

    /// `line` is what the problem prints after the name of the file.
    fn a_key_outside_the_range_is_reported<K: Key>(line: &str) {
        let folder = folder();
        closed_store_of::<K>(&folder);
        // A sound bucket file with other keys under the name of the first.
        let path = folder.path().join("bucket-000001");
        fs::remove_file(&path).expect("remove");
        let mut bucket = Bucket::<K>::new(3);
        bucket.insert(key(15), 1, b"inside").expect("insert");
        bucket.insert(key(21), 2, b"above").expect("insert");
        bucket.insert(key(9), 3, b"below").expect("insert");
        write_bucket_file(&path, &bucket).expect("write the bucket file");
        let problems = problems(&folder);
        assert_eq!(
            problems,
            [Problem::KeyOutsideRange {
                file: name("bucket-000001"),
                key: key::<K>(21).to_text(),
                low: key::<K>(10).to_text(),
                high: key::<K>(20).to_text(),
            }]
        );
        assert_eq!(problems[0].to_string(), format!("bucket-000001: {line}"));
    }

    #[test]
    fn a_key_of_text_or_a_float_key_outside_the_range_is_reported_and_printed_as_text() {
        a_key_outside_the_range_is_reported::<String>(
            "the key 0021 is outside the range 0010 to 0020 that the list of the store's \
             state gives for this bucket file",
        );
        a_key_outside_the_range_is_reported::<FloatKey>(
            "the key 21 is outside the range 10 to 20 that the list of the store's state \
             gives for this bucket file",
        );
    }

    fn a_damaged_log_end_is_reported<K: Key>() {
        let folder = folder();
        let store = Store::<K>::open(folder.path()).expect("open the store");
        store.put(key(1), b"one").expect("put");
        let good = fs::metadata(folder.path().join("store-log"))
            .expect("the log")
            .len();
        store.put(key(2), b"two").expect("put");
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
            }],
            "{:?}",
            K::TYPE
        );
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn a_log_of_text_keys_or_float_keys_with_a_half_written_end_is_reported() {
        for_text_and_float!(a_damaged_log_end_is_reported);
    }

    fn a_bucket_file_of_u64_keys_cannot_be_used<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        // A sound bucket file of `u64` keys under the name of the second,
        // which the list names, and one more the list does not name.
        let mut bucket = Bucket::<u64>::new(1);
        bucket.insert(30, 1, b"value").expect("room");
        let path = folder.path().join("bucket-000002");
        fs::remove_file(&path).expect("remove");
        write_bucket_file(&path, &bucket).expect("write the bucket file");
        write_bucket_file(folder.path().join("bucket-000009"), &bucket)
            .expect("write the bucket file");
        let reason = format!(
            "the bucket file holds keys of the type u64, and keys of the type {} were expected",
            K::TYPE.name()
        );
        let problems = problems(&folder);
        assert_eq!(
            problems,
            [
                Problem::Unusable {
                    file: name("bucket-000002"),
                    reason: reason.clone(),
                },
                Problem::Unusable {
                    file: name("bucket-000009"),
                    reason: reason.clone(),
                },
            ]
        );
        assert_eq!(problems[0].to_string(), format!("bucket-000002: {reason}"));
    }

    #[test]
    fn a_bucket_file_of_another_key_type_than_the_list_of_text_or_float_keys_is_named() {
        for_text_and_float!(a_bucket_file_of_u64_keys_cannot_be_used);
    }

    fn a_log_of_u64_keys_cannot_be_used<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        let path = folder.path().join("store-log");
        fs::remove_file(&path).expect("remove the log");
        drop(LogWriter::<u64>::open(&path).expect("a log of u64 keys"));
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("store-log"),
                reason: format!(
                    "the log file holds keys of the type u64, and keys of the type {} were \
                     expected",
                    K::TYPE.name()
                ),
            }]
        );
    }

    #[test]
    fn a_log_of_another_key_type_than_the_list_of_text_or_float_keys_is_named() {
        for_text_and_float!(a_log_of_u64_keys_cannot_be_used);
    }

    #[test]
    fn a_store_of_signed_keys_is_checked_as_one() {
        let folder = folder();
        let options = Options {
            bucket_capacity: 2,
            max_open_buckets: 1,
            ..Options::default()
        };
        let store = Store::<i64>::open_with(folder.path(), options).expect("open the store");
        for key in [-40, -30, 10, 20] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");
        assert_eq!(key_type(folder.path()).expect("the key type"), KeyType::I64);
        assert_eq!(problems(&folder), []);
    }

    #[test]
    fn a_store_with_a_list_that_is_not_one_is_checked_with_the_key_type_of_its_log() {
        let folder = folder();
        closed_store_of::<String>(&folder);
        fs::write(folder.path().join("store-list"), b"something else").expect("overwrite");
        // The bucket files of text keys are read, and are no problem.
        assert_eq!(
            problems(&folder),
            [Problem::Unusable {
                file: name("store-list"),
                reason: name("the file is not a store list"),
            }]
        );
    }

    fn the_key_type_is_read_from_the_list<K: Key>() {
        let folder = folder();
        closed_store_of::<K>(&folder);
        // Not from the log: the folder has none.
        fs::remove_file(folder.path().join("store-log")).expect("remove the log");
        let before = contents(&folder);
        assert!(before.contains_key("store-list"));
        assert_eq!(key_type(folder.path()).expect("the key type"), K::TYPE);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn the_key_type_of_a_store_with_a_list_is_the_one_of_the_list() {
        the_key_type_is_read_from_the_list::<u64>();
        the_key_type_is_read_from_the_list::<i64>();
        the_key_type_is_read_from_the_list::<FloatKey>();
        the_key_type_is_read_from_the_list::<String>();
    }

    fn the_key_type_is_read_from_the_log<K: Key>() {
        let folder = folder();
        let store = Store::<K>::open(folder.path()).expect("open the store");
        store.put(key(1), b"one").expect("put");
        drop(store);
        let before = contents(&folder);
        assert!(before.contains_key("store-log"));
        assert!(!before.contains_key("store-list"));
        assert_eq!(key_type(folder.path()).expect("the key type"), K::TYPE);
        assert_eq!(contents(&folder), before);
    }

    #[test]
    fn the_key_type_of_a_store_with_only_a_log_is_the_one_of_the_log() {
        the_key_type_is_read_from_the_log::<u64>();
        the_key_type_is_read_from_the_log::<i64>();
        the_key_type_is_read_from_the_log::<FloatKey>();
        the_key_type_is_read_from_the_log::<String>();
    }

    #[test]
    fn the_key_type_of_a_store_with_a_list_and_a_log_is_the_one_of_the_list() {
        let folder = folder();
        closed_store_of::<String>(&folder);
        let path = folder.path().join("store-log");
        fs::remove_file(&path).expect("remove the log");
        drop(LogWriter::<u64>::open(&path).expect("a log of u64 keys"));
        assert_eq!(
            key_type(folder.path()).expect("the key type"),
            KeyType::Text
        );
    }

    #[test]
    fn the_key_type_of_a_list_of_version_2_is_u64() {
        let folder = folder();
        // A list of version 2, laid out by hand: it names no key type. It
        // has no bucket file and one open bucket that owns every key.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLISTORE");
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes()); // the next bucket id
        bytes.extend_from_slice(&1u64.to_le_bytes()); // the next sequence number
        bytes.extend_from_slice(&0u64.to_le_bytes()); // no bucket file
        bytes.extend_from_slice(&1u64.to_le_bytes()); // one owned range
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&u64::MAX.to_le_bytes());
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        fs::write(folder.path().join("store-list"), bytes).expect("write the list");
        let before = contents(&folder);
        assert_eq!(key_type(folder.path()).expect("the key type"), KeyType::U64);
        assert_eq!(problems(&folder), []);
        assert_eq!(contents(&folder), before);
        // The list is one a store of `u64` keys opens.
        Store::<u64>::open_existing(folder.path()).expect("open the store");
    }

    #[test]
    fn the_key_type_of_a_folder_with_no_store_is_an_error_and_nothing_is_created() {
        let folder = folder();
        let missing = folder.path().join("none");
        assert!(matches!(key_type(&missing), Err(Error::NoStore)));
        assert!(!missing.exists());
        assert!(matches!(key_type(folder.path()), Err(Error::NoStore)));
        assert!(matches!(
            Store::<u64>::open_existing(folder.path()),
            Err(Error::NoStore)
        ));
        assert!(contents(&folder).is_empty());
    }

    #[test]
    fn the_key_type_of_a_list_or_a_log_that_cannot_be_read_is_the_error_of_that_file() {
        let folder = folder();
        closed_store_of::<String>(&folder);
        change(&folder, "store-list", |bytes| bytes[12] = 9);
        assert!(matches!(
            key_type(folder.path()),
            Err(Error::StoreList(StoreListError::UnknownKeyType(9)))
        ));
        change(&folder, "store-list", |bytes| bytes[8] = 7);
        assert!(matches!(
            key_type(folder.path()),
            Err(Error::StoreList(StoreListError::UnknownVersion(7)))
        ));
        change(&folder, "store-list", |bytes| bytes.truncate(10));
        assert!(matches!(
            key_type(folder.path()),
            Err(Error::StoreList(StoreListError::Truncated))
        ));
        fs::write(folder.path().join("store-list"), b"something else").expect("overwrite");
        assert!(matches!(
            key_type(folder.path()),
            Err(Error::StoreList(StoreListError::BadMarker))
        ));

        // With no list, the log is read.
        fs::remove_file(folder.path().join("store-list")).expect("remove the list");
        assert_eq!(
            key_type(folder.path()).expect("the key type"),
            KeyType::Text
        );
        fs::write(folder.path().join("store-log"), b"not a log at all").expect("overwrite");
        assert!(matches!(
            key_type(folder.path()),
            Err(Error::Log(LogError::BadMarker))
        ));

        // Bucket files with neither a list nor a log name no key type.
        fs::remove_file(folder.path().join("store-log")).expect("remove the log");
        assert!(matches!(key_type(folder.path()), Err(Error::MissingList)));
    }

    #[test]
    fn the_key_type_of_a_store_that_is_open_is_told() {
        let folder = folder();
        let store = Store::<FloatKey>::open(folder.path()).expect("open the store");
        assert_eq!(
            key_type(folder.path()).expect("the key type"),
            KeyType::Float
        );
        store.close().expect("close");
    }
}
