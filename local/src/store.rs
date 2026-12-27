//! The store a program opens on a folder.
//!
//! Entries go into one open bucket in memory. A full bucket is written into
//! the folder as one bucket file, `bucket-000001`, `bucket-000002` and so on,
//! and its key range goes into the range index. A lookup reads the open
//! bucket and the bucket files the index names for the key, and a scan
//! reads the open bucket and the bucket files the index names for the range.
//!
//! On close the open bucket is written as a bucket file too, and the state
//! of the store is written into the folder as the store list: every bucket
//! file with its key range, the next bucket id and the next sequence number.
//! Opening the folder again loads that list. Its format is described in
//! `store_list.rs`.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use pli_engine::{read_bucket_file, write_bucket_file, Bucket, BucketId, Interval, IntervalIndex};

use crate::store_list::{read_store_list, write_store_list, StoreList};
use crate::{Error, Options};

/// What the name of every bucket file starts with. The bucket id follows.
const BUCKET_FILE_PREFIX: &str = "bucket-";

/// A key-value store opened on a folder. Keys are `u64`, values are bytes.
///
/// Entries wait in an open bucket in memory. When the bucket is full it is
/// written into the folder as one bucket file, and a new empty bucket takes
/// its place.
///
/// # What is safe
///
/// Data is safe after [`Store::close`] has returned: `close` writes the open
/// bucket and the list of the store's state into the folder, and
/// [`Store::open`] on that folder gives the same data back.
///
/// Nothing else is safe yet. A store that is dropped, or whose program ends,
/// without `close` loses everything that was written since it was opened,
/// the entries that are already in bucket files included: the list in the
/// folder is still the one of the close before, and those files are not in
/// it. A store that was never closed has no list at all, and its folder
/// cannot be opened again. Crash recovery is a later milestone.
#[derive(Debug)]
pub struct Store {
    folder: PathBuf,
    bucket_capacity: usize,
    /// The bucket in memory that new entries go into.
    open: Bucket,
    /// The id the open bucket gets when it is written. The first is 1.
    open_id: u64,
    /// The key ranges of the bucket files.
    index: IntervalIndex,
    /// Every bucket file with its key range, in ascending order of id. This
    /// is what the store list is written from.
    buckets: Vec<(BucketId, Interval)>,
    /// The sequence number of the last entry put. The first entry gets 1.
    last_sequence: u64,
}

impl Store {
    /// Opens the store on `folder` with the default options.
    ///
    /// A missing folder is created, and a folder with no store in it gets a
    /// new, empty store. A folder with the list that [`Store::close`] wrote
    /// gives the closed store back: its bucket files go into the index with
    /// the key ranges in the list, and bucket ids and sequence numbers go on
    /// where the store stopped. No bucket file is read for this.
    ///
    /// It is an error, and nothing in the folder is changed, when the folder
    /// holds bucket files but no list, when the list is damaged, cut short
    /// or of an unknown version, and when the list names a bucket file that
    /// is missing.
    pub fn open(folder: impl AsRef<Path>) -> Result<Store, Error> {
        Store::open_with(folder, Options::default())
    }

    /// Opens the store on `folder` as [`Store::open`] does, with these
    /// options. A bucket capacity of 0 is an error.
    pub fn open_with(folder: impl AsRef<Path>, options: Options) -> Result<Store, Error> {
        if options.bucket_capacity == 0 {
            return Err(Error::ZeroBucketCapacity);
        }
        let folder = folder.as_ref();
        fs::create_dir_all(folder)?;
        let list = match read_store_list(folder)? {
            Some(list) => list,
            None => {
                for entry in fs::read_dir(folder)? {
                    let name = entry?.file_name();
                    if name.to_string_lossy().starts_with(BUCKET_FILE_PREFIX) {
                        return Err(Error::MissingList);
                    }
                }
                StoreList {
                    buckets: Vec::new(),
                    next_bucket_id: 1,
                    next_sequence: 1,
                }
            }
        };
        let mut index = IntervalIndex::new();
        for &(id, interval) in &list.buckets {
            let name = bucket_file_name(id);
            if !folder.join(&name).is_file() {
                return Err(Error::MissingBucketFile(name));
            }
            index.insert(interval, id);
        }
        Ok(Store {
            folder: folder.to_path_buf(),
            bucket_capacity: options.bucket_capacity,
            open: Bucket::new(options.bucket_capacity),
            open_id: list.next_bucket_id,
            index,
            buckets: list.buckets,
            last_sequence: list.next_sequence - 1,
        })
    }

    /// Stores `value` under `key`. A key can be put again with a new value:
    /// from then on [`Store::get`] returns only the newest one.
    ///
    /// The entry gets the next sequence number and goes into the open bucket.
    /// When that fills the bucket, the bucket is written to disk.
    ///
    /// An old value is not removed. It stays where it is, in the open bucket
    /// or in its bucket file on disk, until buckets are merged in a later
    /// milestone. It is never returned.
    pub fn put(&mut self, key: u64, value: &[u8]) -> Result<(), Error> {
        // Only after an earlier write of the full bucket failed.
        if self.open.is_full() {
            self.flush()?;
        }
        let sequence = self.last_sequence + 1;
        self.open
            .insert(key, sequence, value)
            .expect("the open bucket has room");
        self.last_sequence = sequence;
        if self.open.is_full() {
            self.flush()?;
        }
        Ok(())
    }

    /// Returns the value stored under `key`, or `None` when the key was
    /// never put.
    ///
    /// It looks in the open bucket and in the bucket files the index names
    /// for the key, and returns the value with the highest sequence number.
    pub fn get(&self, key: u64) -> Result<Option<Vec<u8>>, Error> {
        let mut newest: Option<(Vec<u8>, u64)> = self
            .open
            .get(key)
            .map(|(value, sequence)| (value.to_vec(), sequence));
        let point = Interval::new(key, key).expect("a key is not above itself");
        for id in self.index.search(&point) {
            let bucket = read_bucket_file(self.bucket_path(id))?;
            if let Some((value, sequence)) = bucket.get(key) {
                if newest.as_ref().is_none_or(|&(_, held)| sequence > held) {
                    newest = Some((value.to_vec(), sequence));
                }
            }
        }
        Ok(newest.map(|(value, _)| value))
    }

    /// Returns the entries whose keys are in `range`, as pairs of key and
    /// value, sorted by key, ascending. A key that was put several times is
    /// there once, with its newest value. When no key is in the range the
    /// list is empty.
    ///
    /// It reads the open bucket and the bucket files the index names for the
    /// range, and no other file.
    pub fn scan(&self, range: Interval) -> Result<Vec<(u64, Vec<u8>)>, Error> {
        // For every key in the range, its newest value so far and the
        // sequence number of that value. The map keeps the keys sorted.
        let mut newest: BTreeMap<u64, (Vec<u8>, u64)> = BTreeMap::new();
        collect_newest(&mut newest, &self.open, &range);
        for id in self.index.search(&range) {
            let bucket = read_bucket_file(self.bucket_path(id))?;
            collect_newest(&mut newest, &bucket, &range);
        }
        Ok(newest
            .into_iter()
            .map(|(key, (value, _))| (key, value))
            .collect())
    }

    /// Closes the store, and makes its data safe.
    ///
    /// The open bucket is written as a bucket file, if it holds entries.
    /// Then the list of the store's state is written into the folder, in
    /// place of the list of an earlier close. When `close` has returned
    /// without an error, [`Store::open`] on the folder gives the data back.
    pub fn close(mut self) -> Result<(), Error> {
        self.flush()?;
        let list = StoreList {
            buckets: self.buckets,
            next_bucket_id: self.open_id,
            next_sequence: self.last_sequence + 1,
        };
        write_store_list(&self.folder, &list)?;
        Ok(())
    }

    /// Writes the open bucket to its file, adds its key range to the index
    /// and makes a new empty bucket the open one.
    fn flush(&mut self) -> Result<(), Error> {
        let Some(interval) = self.open.interval() else {
            return Ok(());
        };
        let id = BucketId(self.open_id);
        let path = self.bucket_path(id);
        // A file can be there under this id: a store that was opened on this
        // folder and not closed wrote it, and the store list does not name
        // it. Its entries are lost already, so this bucket takes its place.
        match fs::remove_file(&path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        write_bucket_file(path, &self.open)?;
        self.index.insert(interval, id);
        self.buckets.push((id, interval));
        self.open = Bucket::new(self.bucket_capacity);
        self.open_id += 1;
        Ok(())
    }

    /// The path of the file of the bucket `id`.
    fn bucket_path(&self, id: BucketId) -> PathBuf {
        self.folder.join(bucket_file_name(id))
    }
}

/// The name of the file of the bucket `id`.
fn bucket_file_name(id: BucketId) -> String {
    format!("{BUCKET_FILE_PREFIX}{:06}", id.0)
}

/// Adds the entries of `bucket` whose keys are in `range` to `newest`. An
/// entry replaces the one held for its key only when its sequence number is
/// higher.
fn collect_newest(newest: &mut BTreeMap<u64, (Vec<u8>, u64)>, bucket: &Bucket, range: &Interval) {
    for entry in bucket.entries() {
        if !range.contains(entry.key()) {
            continue;
        }
        let held = newest.get(&entry.key());
        if held.is_none_or(|&(_, sequence)| entry.sequence() > sequence) {
            newest.insert(entry.key(), (entry.value().to_vec(), entry.sequence()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store_list;

    fn open(folder: &tempfile::TempDir) -> Store {
        Store::open(folder.path()).expect("open the store")
    }

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    fn open_with_capacity(folder: &tempfile::TempDir, bucket_capacity: usize) -> Store {
        Store::open_with(folder.path(), Options { bucket_capacity }).expect("open the store")
    }

    /// The names of the files in the folder, sorted.
    fn files(folder: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// The key and the sequence number of every entry of a bucket file.
    fn entries_of(folder: &tempfile::TempDir, name: &str) -> Vec<(u64, u64)> {
        read_bucket_file(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .map(|entry| (entry.key(), entry.sequence()))
            .collect()
    }

    #[test]
    fn get_returns_the_value_that_was_put() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(b"five".to_vec()));
        assert_eq!(store.get(6).expect("get"), Some(b"six".to_vec()));
    }

    #[test]
    fn get_returns_none_for_a_key_that_was_never_put() {
        let folder = folder();
        let mut store = open(&folder);
        assert_eq!(store.get(5).expect("get"), None);
        store.put(5, b"five").expect("put");
        assert_eq!(store.get(4).expect("get"), None);
    }

    #[test]
    fn put_replaces_an_earlier_value_of_the_same_key() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"old").expect("put");
        store.put(5, b"new and longer").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(b"new and longer".to_vec()));
    }

    #[test]
    fn an_empty_value_is_a_value() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(Vec::new()));
    }

    #[test]
    fn the_lowest_and_the_highest_key_are_stored() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(0, b"lowest").expect("put");
        store.put(u64::MAX, b"highest").expect("put");
        assert_eq!(store.get(0).expect("get"), Some(b"lowest".to_vec()));
        assert_eq!(store.get(u64::MAX).expect("get"), Some(b"highest".to_vec()));
    }

    #[test]
    fn open_creates_a_missing_folder() {
        let parent = folder();
        let missing = parent.path().join("a").join("b");
        let store = Store::open(&missing).expect("open the store");
        assert!(missing.is_dir());
        store.close().expect("close");
    }

    #[test]
    fn open_fails_when_the_path_is_a_file() {
        let parent = folder();
        let file = parent.path().join("file");
        std::fs::write(&file, b"x").expect("write a file");
        assert!(matches!(Store::open(&file), Err(Error::Io(_))));
    }

    #[test]
    fn nothing_is_written_while_the_bucket_is_not_full_and_the_store_is_open() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
    }

    #[test]
    fn close_writes_the_open_bucket_as_a_bucket_file_and_then_the_list() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        for key in [40u64, 10, 30] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(files(&folder), ["bucket-000001"]);
        store.close().expect("close");

        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", store_list::FILE_NAME]
        );
        assert_eq!(entries_of(&folder, "bucket-000002"), [(30, 3)]);
        let list = read_store_list(folder.path()).expect("read the list");
        let expected = StoreList {
            buckets: vec![(BucketId(1), range(10, 40)), (BucketId(2), range(30, 30))],
            next_bucket_id: 3,
            next_sequence: 4,
        };
        assert_eq!(list, Some(expected));
    }

    #[test]
    fn close_writes_no_bucket_file_for_an_empty_open_bucket() {
        // A store with no entry at all, and one whose last put filled the
        // open bucket.
        let empty = folder();
        open(&empty).close().expect("close");
        assert_eq!(files(&empty), [store_list::FILE_NAME]);
        let list = read_store_list(empty.path()).expect("read the list");
        let expected = StoreList {
            buckets: Vec::new(),
            next_bucket_id: 1,
            next_sequence: 1,
        };
        assert_eq!(list, Some(expected));

        let full = folder();
        let mut store = open_with_capacity(&full, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.close().expect("close");
        assert_eq!(files(&full), ["bucket-000001", store_list::FILE_NAME]);
    }

    #[test]
    fn a_store_closed_and_opened_again_has_its_data() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.get(5).expect("get"), Some(b"five".to_vec()));
        assert_eq!(store.get(4).expect("get"), None);
    }

    /// A closed store with a capacity of 2 and the keys 10, 30 and 20: the
    /// files `bucket-000001`, `bucket-000002` and the list.
    fn closed_store(folder: &tempfile::TempDir) {
        let mut store = open_with_capacity(folder, 2);
        for key in [10u64, 30, 20] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        store.close().expect("close");
    }

    /// The name and the bytes of every file in the folder.
    fn contents(folder: &tempfile::TempDir) -> Vec<(String, Vec<u8>)> {
        files(folder)
            .into_iter()
            .map(|name| {
                let bytes = fs::read(folder.path().join(&name)).expect("read the file");
                (name, bytes)
            })
            .collect()
    }

    /// The error `open` gives on the folder, after a check that it changed
    /// nothing in the folder.
    fn refused(folder: &tempfile::TempDir) -> Error {
        let before = contents(folder);
        let error = Store::open(folder.path()).expect_err("the folder is refused");
        assert_eq!(contents(folder), before, "open changed the folder");
        error
    }

    #[test]
    fn open_builds_the_index_from_the_list_and_continues_ids_and_sequence_numbers() {
        let folder = folder();
        closed_store(&folder);

        let mut store = open_with_capacity(&folder, 2);
        assert!(store.open.is_empty());
        assert_eq!(store.open_id, 3);
        assert_eq!(store.last_sequence, 3);
        assert_eq!(store.index.len(), 2);
        assert_eq!(store.index.search(&range(10, 19)), [BucketId(1)]);
        assert_eq!(
            store.index.search(&range(20, 20)),
            [BucketId(1), BucketId(2)]
        );
        assert_eq!(store.index.search(&range(31, u64::MAX)), []);

        // The next entries get the next sequence numbers and the next id.
        store.put(10, b"newer").expect("put");
        store.put(50, b"v50").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000003"), [(10, 4), (50, 5)]);
        assert_eq!(store.get(10).expect("get"), Some(b"newer".to_vec()));
        store.close().expect("close");

        // The second close writes the list of all three files.
        let store = open(&folder);
        assert_eq!(store.index.len(), 3);
        assert_eq!(store.open_id, 4);
        assert_eq!(store.last_sequence, 5);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(10, "newer"), (20, "v20"), (30, "v30"), (50, "v50")])
        );
    }

    #[test]
    fn open_does_not_read_the_bucket_files() {
        let folder = folder();
        closed_store(&folder);
        // No bucket file can be read back, and the store still opens with
        // everything the list says.
        for name in ["bucket-000001", "bucket-000002"] {
            fs::write(folder.path().join(name), b"not a bucket file").expect("overwrite");
        }
        let store = open(&folder);
        assert_eq!(store.index.len(), 2);
        assert_eq!(store.open_id, 3);
        assert_eq!(store.last_sequence, 3);
        // The files are read only when a key is looked for in them.
        assert!(matches!(store.get(10), Err(Error::BucketFile(_))));
        assert_eq!(store.get(99).expect("get"), None);
    }

    #[test]
    fn open_refuses_bucket_files_without_a_list() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join(store_list::FILE_NAME)).expect("remove the list");
        assert!(matches!(refused(&folder), Error::MissingList));
    }

    #[test]
    fn open_refuses_the_bucket_files_of_a_store_that_was_never_closed() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 1);
        store.put(7, b"seven").expect("put");
        drop(store);
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert!(matches!(refused(&folder), Error::MissingList));
        let with_options = Store::open_with(folder.path(), Options::default());
        assert!(matches!(with_options, Err(Error::MissingList)));
    }

    #[test]
    fn open_refuses_a_damaged_list() {
        let folder = folder();
        closed_store(&folder);
        let list = folder.path().join(store_list::FILE_NAME);
        let mut bytes = fs::read(&list).expect("read the list");
        bytes[20] ^= 0x01;
        fs::write(&list, &bytes).expect("write the list");
        assert!(matches!(
            refused(&folder),
            Error::StoreList(crate::StoreListError::ChecksumMismatch)
        ));
    }

    #[test]
    fn open_refuses_a_list_that_is_cut_short() {
        let folder = folder();
        closed_store(&folder);
        let list = folder.path().join(store_list::FILE_NAME);
        let bytes = fs::read(&list).expect("read the list");
        for length in [bytes.len() - 1, bytes.len() / 2, 0] {
            fs::write(&list, &bytes[..length]).expect("write the list");
            assert!(matches!(
                refused(&folder),
                Error::StoreList(crate::StoreListError::Truncated)
            ));
        }
    }

    #[test]
    fn open_refuses_a_list_with_an_unknown_version() {
        let folder = folder();
        closed_store(&folder);
        let list = folder.path().join(store_list::FILE_NAME);
        let mut bytes = fs::read(&list).expect("read the list");
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        fs::write(&list, &bytes).expect("write the list");
        assert!(matches!(
            refused(&folder),
            Error::StoreList(crate::StoreListError::UnknownVersion(2))
        ));
    }

    #[test]
    fn open_refuses_a_list_that_names_a_missing_bucket_file() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove a bucket file");
        let error = refused(&folder);
        assert!(matches!(&error, Error::MissingBucketFile(name) if name == "bucket-000001"));
    }

    #[test]
    fn a_store_dropped_without_close_loses_what_was_written_since_it_was_opened() {
        let folder = folder();
        closed_store(&folder);
        let mut store = open_with_capacity(&folder, 2);
        store.put(10, b"lost").expect("put");
        store.put(70, b"lost").expect("put");
        store.put(80, b"lost").expect("put");
        drop(store);
        // The bucket file of the lost entries is there. The list is the old
        // one and does not name it.
        assert_eq!(entries_of(&folder, "bucket-000003"), [(10, 4), (70, 5)]);

        let mut store = open_with_capacity(&folder, 2);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(10, "v10"), (20, "v20"), (30, "v30")])
        );
        // The next full bucket takes the place of the file that was left.
        store.put(40, b"v40").expect("put");
        store.put(50, b"v50").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000003"), [(40, 4), (50, 5)]);
        assert_eq!(store.get(70).expect("get"), None);
        assert_eq!(store.get(10).expect("get"), Some(b"v10".to_vec()));
        store.close().expect("close");
        assert_eq!(
            open(&folder).scan(range(0, u64::MAX)).expect("scan").len(),
            5
        );
    }

    #[test]
    fn open_uses_the_default_bucket_capacity() {
        let folder = folder();
        let mut store = open(&folder);
        for key in 0..999 {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(files(&folder), [] as [&str; 0]);
        store.put(999, b"value").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
    }

    #[test]
    fn a_bucket_capacity_of_zero_is_refused() {
        let folder = folder();
        let result = Store::open_with(folder.path(), Options { bucket_capacity: 0 });
        assert!(matches!(result, Err(Error::ZeroBucketCapacity)));
    }

    #[test]
    fn no_file_is_written_before_the_bucket_is_full() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 3);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
    }

    #[test]
    fn one_file_is_written_exactly_when_the_bucket_is_full() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 3);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        store.put(4, b"four").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        // The new open bucket is empty: two more entries write nothing.
        store.put(7, b"seven").expect("put");
        store.put(8, b"eight").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        store.put(9, b"nine").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
    }

    #[test]
    fn sequence_numbers_start_at_1_and_bucket_ids_grow_by_one() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        for key in [40, 10, 30, 10, 20, 50] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", "bucket-000003"]
        );
        assert_eq!(entries_of(&folder, "bucket-000001"), [(40, 1), (10, 2)]);
        assert_eq!(entries_of(&folder, "bucket-000002"), [(30, 3), (10, 4)]);
        assert_eq!(entries_of(&folder, "bucket-000003"), [(20, 5), (50, 6)]);
    }

    #[test]
    fn the_key_range_of_a_written_bucket_is_added_to_the_index() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(10, b"a").expect("put");
        assert!(store.index.is_empty());
        store.put(20, b"b").expect("put");
        store.put(15, b"c").expect("put");
        store.put(40, b"d").expect("put");
        assert_eq!(store.index.len(), 2);
        assert!(store.open.is_empty());

        let search = |low, high| {
            store
                .index
                .search(&Interval::new(low, high).expect("low <= high"))
        };
        assert_eq!(search(10, 14), [BucketId(1)]);
        assert_eq!(search(15, 20), [BucketId(1), BucketId(2)]);
        assert_eq!(search(21, 40), [BucketId(2)]);
        assert_eq!(search(41, u64::MAX), []);
        assert_eq!(search(0, 9), []);
    }

    #[test]
    fn get_finds_a_key_in_memory_in_a_file_and_not_a_missing_one() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(10, b"in a file").expect("put");
        store.put(30, b"in a file too").expect("put");
        store.put(20, b"in memory").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);

        assert_eq!(store.get(20).expect("get"), Some(b"in memory".to_vec()));
        assert_eq!(store.get(10).expect("get"), Some(b"in a file".to_vec()));
        assert_eq!(store.get(30).expect("get"), Some(b"in a file too".to_vec()));
        // Outside every range, and inside the range of the file.
        assert_eq!(store.get(99).expect("get"), None);
        assert_eq!(store.get(15).expect("get"), None);
    }

    #[test]
    fn get_returns_the_value_with_the_highest_sequence_number() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        // Old value in a file, new value in memory.
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(store.get(1).expect("get"), Some(b"new".to_vec()));
        // Old and new value in two files, nothing in memory.
        store.put(3, b"three").expect("put");
        assert_eq!(files(&folder).len(), 2);
        assert_eq!(store.get(1).expect("get"), Some(b"new".to_vec()));
        assert_eq!(store.get(2).expect("get"), Some(b"two".to_vec()));
        // Old and new value in the same file.
        store.put(2, b"second").expect("put");
        store.put(2, b"third").expect("put");
        assert_eq!(files(&folder).len(), 3);
        assert_eq!(store.get(2).expect("get"), Some(b"third".to_vec()));
    }

    /// Which values of `key` a bucket file holds, in arrival order.
    fn values_in_file(folder: &tempfile::TempDir, name: &str, key: u64) -> Vec<Vec<u8>> {
        read_bucket_file(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .filter(|entry| entry.key() == key)
            .map(|entry| entry.value().to_vec())
            .collect()
    }

    #[test]
    fn the_newest_value_wins_when_old_and_new_are_in_the_open_bucket() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 4);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(store.open.len(), 3);
        assert_eq!(store.get(1).expect("get"), Some(b"new".to_vec()));
        assert_eq!(store.get(2).expect("get"), Some(b"two".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_the_old_is_in_a_file_and_the_new_in_the_open_bucket() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(values_in_file(&folder, "bucket-000001", 1), [b"old"]);
        assert_eq!(store.open.get(1), Some((&b"new"[..], 3)));
        assert_eq!(store.get(1).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_old_and_new_are_in_different_files() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        store.put(3, b"three").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(values_in_file(&folder, "bucket-000001", 1), [b"old"]);
        assert_eq!(values_in_file(&folder, "bucket-000002", 1), [b"new"]);
        assert!(store.open.is_empty());
        assert_eq!(store.get(1).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_the_file_with_the_old_value_has_the_wider_range() {
        // The file of the new value is not the last one the index names, and
        // the open bucket holds other keys.
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(5, b"old").expect("put");
        store.put(9, b"nine").expect("put");
        store.put(5, b"new").expect("put");
        store.put(6, b"six").expect("put");
        store.put(0, b"zero").expect("put");
        store.put(7, b"seven").expect("put");
        store.put(4, b"four").expect("put");
        assert_eq!(files(&folder).len(), 3);
        assert_eq!(store.get(5).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_a_key_is_put_many_times_across_many_flushes() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 3);
        // Key 7 is put 50 times, and another key follows every second put.
        // With a capacity of 3 every bucket holds key 7, another key and
        // key 7 again, so each file has two values of key 7.
        for round in 0..50u64 {
            let value = format!("round {round}").into_bytes();
            store.put(7, &value).expect("put");
            assert_eq!(store.get(7).expect("get"), Some(value.clone()));
            if round % 2 == 0 {
                store.put(100 + round, b"other").expect("put");
            }
            assert_eq!(store.get(7).expect("get"), Some(value));
        }
        // 75 entries: 25 files, each with two values of key 7.
        let names = files(&folder);
        assert_eq!(names.len(), 25);
        for name in &names {
            assert_eq!(values_in_file(&folder, name, 7).len(), 2);
        }
        assert_eq!(store.get(7).expect("get"), Some(b"round 49".to_vec()));
    }

    #[test]
    fn flushed_entries_are_read_from_their_file_not_from_memory() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.put(9, b"nine").expect("put");
        assert_eq!(store.open.len(), 1);
        assert_eq!(store.get(1).expect("get"), Some(b"one".to_vec()));

        // Without the file the flushed entries are gone, the others are not.
        std::fs::remove_file(folder.path().join("bucket-000001")).expect("remove the file");
        assert!(matches!(store.get(1), Err(Error::BucketFile(_))));
        assert!(matches!(store.get(2), Err(Error::BucketFile(_))));
        assert_eq!(store.get(9).expect("get"), Some(b"nine".to_vec()));
    }

    #[test]
    fn with_a_capacity_of_1_every_put_writes_a_file() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 1);
        store.put(7, b"seven").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        store.put(3, b"three").expect("put");
        store.put(7, b"seven again").expect("put");
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", "bucket-000003"]
        );
        assert!(store.open.is_empty());

        assert_eq!(store.get(7).expect("get"), Some(b"seven again".to_vec()));
        assert_eq!(store.get(3).expect("get"), Some(b"three".to_vec()));
        assert_eq!(store.get(5).expect("get"), None);
    }

    fn range(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    /// The pairs a scan must return, from keys and text values.
    fn pairs(expected: &[(u64, &str)]) -> Vec<(u64, Vec<u8>)> {
        expected
            .iter()
            .map(|&(key, value)| (key, value.as_bytes().to_vec()))
            .collect()
    }

    /// A store with a capacity of 2: the keys 10, 30, 20 and 50 are in two
    /// bucket files and the key 40 is in the open bucket.
    fn store_for_scans(folder: &tempfile::TempDir) -> Store {
        let mut store = open_with_capacity(folder, 2);
        for key in [10u64, 30, 20, 50, 40] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        assert_eq!(files(folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(store.open.len(), 1);
        store
    }

    #[test]
    fn scan_of_an_empty_store_is_an_empty_list() {
        let folder = folder();
        let store = open(&folder);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), []);
    }

    #[test]
    fn scan_of_a_range_with_no_keys_is_an_empty_list() {
        let folder = folder();
        let store = store_for_scans(&folder);
        // Below all keys, above all keys, and between two keys.
        assert_eq!(store.scan(range(0, 9)).expect("scan"), []);
        assert_eq!(store.scan(range(51, u64::MAX)).expect("scan"), []);
        assert_eq!(store.scan(range(21, 29)).expect("scan"), []);
    }

    #[test]
    fn scan_of_a_range_of_one_key_returns_that_key() {
        let folder = folder();
        let store = store_for_scans(&folder);
        // In a bucket file, in the open bucket, and a key that was never put.
        assert_eq!(
            store.scan(range(30, 30)).expect("scan"),
            pairs(&[(30, "v30")])
        );
        assert_eq!(
            store.scan(range(40, 40)).expect("scan"),
            pairs(&[(40, "v40")])
        );
        assert_eq!(store.scan(range(35, 35)).expect("scan"), []);
    }

    #[test]
    fn scan_of_a_range_that_covers_everything_returns_every_key_sorted() {
        let folder = folder();
        let store = store_for_scans(&folder);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[
                (10, "v10"),
                (20, "v20"),
                (30, "v30"),
                (40, "v40"),
                (50, "v50")
            ])
        );
    }

    #[test]
    fn scan_includes_the_keys_at_both_ends_of_the_range() {
        let folder = folder();
        let store = store_for_scans(&folder);
        assert_eq!(
            store.scan(range(20, 40)).expect("scan"),
            pairs(&[(20, "v20"), (30, "v30"), (40, "v40")])
        );
        // One past each end, the keys at the ends are left out.
        assert_eq!(
            store.scan(range(21, 39)).expect("scan"),
            pairs(&[(30, "v30")])
        );
    }

    #[test]
    fn scan_includes_the_lowest_and_the_highest_key() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(0, b"lowest").expect("put");
        store.put(u64::MAX, b"highest").expect("put");
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(0, "lowest"), (u64::MAX, "highest")])
        );
    }

    #[test]
    fn scan_returns_an_overwritten_key_once_with_its_newest_value() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        // Key 1: old value in a file, new value in the open bucket.
        // Key 2: old and new value in two files.
        // Key 3: old and new value in the same file.
        for (key, value) in [
            (1u64, "old"),
            (2, "old"),
            (3, "old"),
            (3, "new 3"),
            (2, "new 2"),
            (5, "five"),
            (1, "new 1"),
        ] {
            store.put(key, value.as_bytes()).expect("put");
        }
        assert_eq!(files(&folder).len(), 3);
        assert_eq!(store.open.len(), 1);

        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "new 1"), (2, "new 2"), (3, "new 3"), (5, "five"),])
        );
    }

    #[test]
    fn scan_returns_the_newest_value_when_old_and_new_are_in_the_open_bucket() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 4);
        store.put(4, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(4, b"new").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(
            store.scan(range(0, 9)).expect("scan"),
            pairs(&[(2, "two"), (4, "new")])
        );
    }

    #[test]
    fn scan_returns_the_newest_value_when_the_file_of_the_old_value_is_read_last() {
        // The open bucket is read first and holds the newest value, and the
        // files hold older ones: a later read must not replace a newer value.
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(5, b"oldest").expect("put");
        store.put(9, b"nine").expect("put");
        store.put(5, b"older").expect("put");
        store.put(6, b"six").expect("put");
        store.put(5, b"newest").expect("put");
        assert_eq!(files(&folder).len(), 2);
        assert_eq!(
            store.scan(range(5, 5)).expect("scan"),
            pairs(&[(5, "newest")])
        );
    }

    #[test]
    fn scan_reads_the_files_the_index_names_for_the_range_and_no_other_file() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        for key in [10u64, 20, 30, 40, 25] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        // bucket-000001 holds 10 to 20, bucket-000002 holds 30 to 40, and 25
        // is in the open bucket.
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);

        // Without the second file, a scan that the index sends only to the
        // first file and to the open bucket still works.
        std::fs::remove_file(folder.path().join("bucket-000002")).expect("remove the file");
        assert_eq!(
            store.scan(range(0, 29)).expect("scan"),
            pairs(&[(10, "v10"), (20, "v20"), (25, "v25")])
        );
        assert_eq!(
            store.scan(range(21, 29)).expect("scan"),
            pairs(&[(25, "v25")])
        );
        // A scan that reaches the range of the missing file is an error:
        // flushed entries come from their file, not from memory.
        assert!(matches!(
            store.scan(range(0, 30)),
            Err(Error::BucketFile(_))
        ));
        assert!(matches!(
            store.scan(range(40, u64::MAX)),
            Err(Error::BucketFile(_))
        ));
    }

    #[test]
    fn open_accepts_a_folder_with_other_files() {
        let folder = folder();
        std::fs::write(folder.path().join("notes.txt"), b"x").expect("write a file");
        let mut store = open(&folder);
        store.put(1, b"one").expect("put");
        assert_eq!(store.get(1).expect("get"), Some(b"one".to_vec()));
    }
}
