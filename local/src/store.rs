//! The store a program opens on a folder.
//!
//! Entries go into open buckets in memory: a put is an entry with a value,
//! and a delete is an entry that says the key is gone. Each open bucket owns
//! a part of the key space, and a key goes to the open bucket that owns it.
//! The owned ranges never overlap and together cover every key. A new store
//! has one open bucket that owns every key.
//!
//! A full bucket is written into the folder as one bucket file,
//! `bucket-000001`, `bucket-000002` and so on, and the range of the keys it
//! really holds goes into the range index. Then, while the store has fewer
//! open buckets than `Options::max_open_buckets`, the range the bucket owned
//! is split in two at the median of the keys it held, and two empty open
//! buckets take the halves. So the open buckets get narrow ranges, and the
//! bucket files with them. A lookup reads the open bucket that owns the key
//! and the bucket files the index names for the key, and a scan reads the
//! open buckets and the bucket files the index names for the range.
//!
//! On close every open bucket that holds entries is written as a bucket file
//! too, and the state of the store is written into the folder as the store
//! list: every bucket file with its key range, the owned ranges of the open
//! buckets, the next bucket id and the next sequence number. Opening the
//! folder again loads that list. Its format is described in `store_list.rs`.
//!
//! # The files in the folder, and their temporary names
//!
//! ```text
//! real name        temporary name       what
//! bucket-000001    bucket-000001.tmp    the bucket file of the bucket 1
//! store-list       store-list.tmp       the list of the store's state
//! ```
//!
//! The name of a bucket file is `bucket-` and the bucket id in decimal
//! digits, at least six of them. Its temporary name is that name with
//! `.tmp` at the end. Every file is written under its temporary name, in
//! the store's folder, and renamed to its real name when it is complete, so
//! a crash never leaves a half-written file under a real name. It can leave
//! a file under a temporary name. [`Store::open`] removes the files with
//! these temporary names, and no other file.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use pli_engine::{
    read_bucket_file, write_bucket_file, Bucket, BucketId, Interval, IntervalIndex,
    BUCKET_FILE_TEMPORARY_SUFFIX,
};

use crate::store_list::{self, read_store_list, write_store_list, StoreList};
use crate::{Error, Options};

/// What the name of every bucket file starts with. The bucket id follows.
const BUCKET_FILE_PREFIX: &str = "bucket-";

/// Counts of a store since it was opened, from [`Store::counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// The bucket files read by [`Store::get`] since the store was opened.
    /// A file counts once for every time it is read.
    pub files_read_by_get: u64,
    /// The bucket files read by [`Store::scan`] since the store was opened.
    /// A file counts once for every time it is read.
    pub files_read_by_scan: u64,
    /// The bucket files of the store on disk now.
    pub bucket_files: u64,
}

/// A bucket in memory that new entries go into, and the part of the key
/// space it owns.
#[derive(Debug)]
struct OpenBucket {
    /// The keys this bucket takes, both ends included.
    range: Interval,
    bucket: Bucket,
}

/// A key-value store opened on a folder. Keys are `u64`, values are bytes.
///
/// Entries wait in open buckets in memory, each in the open bucket that owns
/// its key. When a bucket is full it is written into the folder as one
/// bucket file. While the store has fewer open buckets than
/// [`Options::max_open_buckets`], two empty buckets then take its place,
/// each with one half of its range; after that, one empty bucket with the
/// same range.
///
/// # What is safe
///
/// Data is safe after [`Store::close`] has returned: `close` writes the open
/// buckets and the list of the store's state into the folder and forces
/// them to disk, and [`Store::open`] on that folder gives the same data
/// back.
///
/// No file of the store is ever half-written under its real name: every file
/// is written under a temporary name and renamed when it is complete.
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
    max_open_buckets: usize,
    /// The buckets in memory that new entries go into, in ascending order of
    /// the ranges they own. The ranges do not overlap and together cover
    /// every key, so there is always at least one open bucket.
    open: Vec<OpenBucket>,
    /// The id the next bucket file gets. The first is 1.
    next_bucket_id: u64,
    /// The key ranges of the bucket files.
    index: IntervalIndex,
    /// Every bucket file with its key range, in ascending order of id. This
    /// is what the store list is written from.
    buckets: Vec<(BucketId, Interval)>,
    /// The number of bucket files the store had when it was opened. The
    /// files in `buckets` after them were written since then, and `close`
    /// forces those to disk.
    buckets_at_open: usize,
    /// The sequence number of the last entry, a put or a delete. The first
    /// entry gets 1.
    last_sequence: u64,
    /// The bucket files `get` has read since the store was opened.
    files_read_by_get: AtomicU64,
    /// The bucket files `scan` has read since the store was opened.
    files_read_by_scan: AtomicU64,
}

impl Store {
    /// Opens the store on `folder` with the default options.
    ///
    /// A missing folder is created, and a folder with no store in it gets a
    /// new, empty store. A folder with the list that [`Store::close`] wrote
    /// gives the closed store back: its bucket files go into the index with
    /// the key ranges in the list, its open buckets own the ranges in the
    /// list, so keys are routed as before, and bucket ids and sequence
    /// numbers go on where the store stopped. No bucket file is read for
    /// this. A list written before the store had several open buckets gives
    /// one open bucket that owns every key.
    ///
    /// Temporary files left in the folder by a write that did not finish are
    /// removed: the file `store-list.tmp`, and every file named as a bucket
    /// file with `.tmp` at the end, `bucket-000001.tmp` for example. No
    /// other file is removed or changed. A temporary file is not a bucket
    /// file, so a folder that holds nothing else of a store gets a new,
    /// empty store.
    ///
    /// It is an error, and nothing in the folder is changed, when the folder
    /// holds bucket files but no list, when the list is damaged, cut short
    /// or of an unknown version, and when the list names a bucket file that
    /// is missing.
    pub fn open(folder: impl AsRef<Path>) -> Result<Store, Error> {
        Store::open_with(folder, Options::default())
    }

    /// Opens the store on `folder` as [`Store::open`] does, with these
    /// options. A bucket capacity of 0 is an error, and so is a limit of 0
    /// open buckets.
    ///
    /// The owned ranges of a closed store are kept as they are, also when
    /// there are more of them than `max_open_buckets` now allows. Then no
    /// range is split any further.
    pub fn open_with(folder: impl AsRef<Path>, options: Options) -> Result<Store, Error> {
        if options.bucket_capacity == 0 {
            return Err(Error::ZeroBucketCapacity);
        }
        if options.max_open_buckets == 0 {
            return Err(Error::ZeroMaxOpenBuckets);
        }
        let folder = folder.as_ref();
        fs::create_dir_all(folder)?;
        let list = match read_store_list(folder)? {
            Some(list) => list,
            None => {
                for entry in fs::read_dir(folder)? {
                    let name = entry?.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(BUCKET_FILE_PREFIX) && !is_temporary_name(&name) {
                        return Err(Error::MissingList);
                    }
                }
                StoreList {
                    buckets: Vec::new(),
                    open_ranges: vec![every_key()],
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
        remove_temporary_files(folder)?;
        Ok(Store {
            folder: folder.to_path_buf(),
            bucket_capacity: options.bucket_capacity,
            max_open_buckets: options.max_open_buckets,
            open: list
                .open_ranges
                .into_iter()
                .map(|range| OpenBucket {
                    range,
                    bucket: Bucket::new(options.bucket_capacity),
                })
                .collect(),
            next_bucket_id: list.next_bucket_id,
            index,
            buckets_at_open: list.buckets.len(),
            buckets: list.buckets,
            last_sequence: list.next_sequence - 1,
            files_read_by_get: AtomicU64::new(0),
            files_read_by_scan: AtomicU64::new(0),
        })
    }

    /// Stores `value` under `key`. A key can be put again with a new value:
    /// from then on [`Store::get`] returns only the newest one.
    ///
    /// The entry gets the next sequence number and goes into the open bucket
    /// that owns the key. When that fills the bucket, the bucket is written
    /// to disk, and its range is split in two while the store has fewer open
    /// buckets than [`Options::max_open_buckets`].
    ///
    /// An old value is not removed. It stays where it is, in an open bucket
    /// or in its bucket file on disk, until buckets are merged in a later
    /// milestone. It is never returned.
    pub fn put(&mut self, key: u64, value: &[u8]) -> Result<(), Error> {
        self.add(key, Some(value))
    }

    /// Deletes `key`: from then on [`Store::get`] returns `None` for it and
    /// [`Store::scan`] leaves it out, until the key is put again. Deleting a
    /// key that was never put, or that is deleted already, is not an error.
    ///
    /// A delete is written like a put, as an entry that says "this key is
    /// gone". The entry gets the next sequence number and goes into the open
    /// bucket that owns the key, and it can fill that bucket, which is then
    /// written to disk as after a put. No bucket file is changed.
    ///
    /// So a delete does not give space back. The delete entry takes a place
    /// itself, and the values of the key stay where they are, in an open
    /// bucket or in their bucket files on disk. The space of a deleted key
    /// is not given back until buckets are merged in a later milestone.
    pub fn delete(&mut self, key: u64) -> Result<(), Error> {
        self.add(key, None)
    }

    /// Adds an entry for `key` with the next sequence number to the open
    /// bucket that owns the key: a put with `Some` value, or a delete with
    /// `None`. Writes the bucket to disk when that fills it.
    fn add(&mut self, key: u64, value: Option<&[u8]>) -> Result<(), Error> {
        let mut at = self.owner(key);
        // Only after an earlier write of the full bucket failed.
        if self.open[at].bucket.is_full() {
            self.flush_full(at)?;
            at = self.owner(key);
        }
        let sequence = self.last_sequence + 1;
        let bucket = &mut self.open[at].bucket;
        match value {
            Some(value) => bucket.insert(key, sequence, value),
            None => bucket.delete(key, sequence),
        }
        .expect("the open bucket has room");
        self.last_sequence = sequence;
        if self.open[at].bucket.is_full() {
            self.flush_full(at)?;
        }
        Ok(())
    }

    /// Returns the value stored under `key`, or `None` when the key was
    /// never put or its newest entry is a delete.
    ///
    /// It looks in the open bucket that owns the key and in the bucket files
    /// the index names for the key, and takes the entry with the highest
    /// sequence number: the value of a put, or `None` for a delete.
    pub fn get(&self, key: u64) -> Result<Option<Vec<u8>>, Error> {
        // The value of the newest entry so far, `None` for a delete, and
        // its sequence number.
        let mut newest: Option<(Option<Vec<u8>>, u64)> = None;
        let mut take = |bucket: &Bucket| {
            if let Some(entry) = bucket.get(key) {
                if newest
                    .as_ref()
                    .is_none_or(|&(_, held)| entry.sequence() > held)
                {
                    newest = Some((entry.value().map(<[u8]>::to_vec), entry.sequence()));
                }
            }
        };
        take(&self.open[self.owner(key)].bucket);
        let point = Interval::new(key, key).expect("a key is not above itself");
        for id in self.index.search(&point) {
            self.files_read_by_get.fetch_add(1, Ordering::Relaxed);
            take(&read_bucket_file(self.bucket_path(id))?);
        }
        Ok(newest.and_then(|(value, _)| value))
    }

    /// Returns the entries whose keys are in `range`, as pairs of key and
    /// value, sorted by key, ascending. A key that was put several times is
    /// there once, with its newest value. A key whose newest entry is a
    /// delete is left out. When no key is in the range the list is empty.
    ///
    /// It reads the open buckets whose ranges reach into the range and the
    /// bucket files the index names for the range, and no other file.
    pub fn scan(&self, range: Interval) -> Result<Vec<(u64, Vec<u8>)>, Error> {
        // For every key in the range, the value of its newest entry so far,
        // `None` for a delete, and the sequence number of that entry. The
        // map keeps the keys sorted.
        let mut newest: BTreeMap<u64, (Option<Vec<u8>>, u64)> = BTreeMap::new();
        for open in &self.open {
            if open.range.overlaps(&range) {
                collect_newest(&mut newest, &open.bucket, &range);
            }
        }
        for id in self.index.search(&range) {
            self.files_read_by_scan.fetch_add(1, Ordering::Relaxed);
            let bucket = read_bucket_file(self.bucket_path(id))?;
            collect_newest(&mut newest, &bucket, &range);
        }
        Ok(newest
            .into_iter()
            .filter_map(|(key, (value, _))| Some((key, value?)))
            .collect())
    }

    /// Closes the store, and makes its data safe.
    ///
    /// Every open bucket that holds entries is written as a bucket file, in
    /// ascending order of the owned ranges. No range is split for this.
    /// Then the list of the store's state is written into the folder, with
    /// the owned ranges, in place of the list of an earlier close. When
    /// `close` has returned without an error, [`Store::open`] on the folder
    /// gives the data back, and routes keys as this store did.
    ///
    /// # What is forced to disk
    ///
    /// Before `close` returns it forces to disk, in this order:
    ///
    /// 1. every bucket file written since the store was opened, the ones
    ///    written when a bucket was full and the ones `close` wrote itself;
    /// 2. the list of the store's state, before it gets its real name;
    /// 3. the folder itself, which is what makes the new names of the files
    ///    last.
    ///
    /// The third step is left out on Windows: a folder cannot be forced to
    /// disk there. On Linux and macOS it is done.
    ///
    /// When forcing fails, `close` returns the error, and the data is not
    /// safe.
    pub fn close(mut self) -> Result<(), Error> {
        for at in 0..self.open.len() {
            self.write(at)?;
        }
        for path in self.written_since_open() {
            // Opened for writing: Windows forces a file to disk only then.
            OpenOptions::new().write(true).open(path)?.sync_all()?;
        }
        let list = StoreList {
            open_ranges: self.open.iter().map(|open| open.range).collect(),
            next_bucket_id: self.next_bucket_id,
            next_sequence: self.last_sequence + 1,
            buckets: self.buckets,
        };
        write_store_list(&self.folder, &list)?;
        sync_folder(&self.folder)?;
        Ok(())
    }

    /// The paths of the bucket files written since the store was opened.
    fn written_since_open(&self) -> Vec<PathBuf> {
        self.buckets[self.buckets_at_open..]
            .iter()
            .map(|&(id, _)| self.bucket_path(id))
            .collect()
    }

    /// Returns the counts of this store since it was opened: the bucket
    /// files read by [`Store::get`] and by [`Store::scan`], and the bucket
    /// files on disk.
    pub fn counts(&self) -> Counts {
        Counts {
            files_read_by_get: self.files_read_by_get.load(Ordering::Relaxed),
            files_read_by_scan: self.files_read_by_scan.load(Ordering::Relaxed),
            bucket_files: self.buckets.len() as u64,
        }
    }

    /// The position in `open` of the open bucket that owns `key`.
    fn owner(&self, key: u64) -> usize {
        // The ranges are in ascending order and the first starts at 0, so
        // the owner is the last bucket whose range starts at or below the key.
        self.open.partition_point(|open| open.range.low() <= key) - 1
    }

    /// Writes the full open bucket at `at` to its file. Then, when the store
    /// has fewer open buckets than the limit and the keys of the bucket were
    /// not all equal, splits the range the bucket owned in two, and two
    /// empty open buckets take the halves. Otherwise the bucket starts empty
    /// again with the same range.
    fn flush_full(&mut self, at: usize) -> Result<(), Error> {
        let Some(written) = self.write(at)? else {
            return Ok(());
        };
        if self.open.len() >= self.max_open_buckets {
            return Ok(());
        }
        let Some((lower, upper)) = split(self.open[at].range, &written) else {
            return Ok(());
        };
        self.open[at].range = lower;
        let upper = OpenBucket {
            range: upper,
            bucket: Bucket::new(self.bucket_capacity),
        };
        self.open.insert(at + 1, upper);
        Ok(())
    }

    /// Writes the open bucket at `at` to its file, adds the range of the
    /// keys it holds to the index and puts a new empty bucket in its place,
    /// with the same owned range. Returns the bucket that was written, or
    /// `None` when the bucket held no entry and nothing was done.
    fn write(&mut self, at: usize) -> Result<Option<Bucket>, Error> {
        let Some(interval) = self.open[at].bucket.interval() else {
            return Ok(None);
        };
        let id = BucketId(self.next_bucket_id);
        let path = self.bucket_path(id);
        // A file can be there under this id: a store that was opened on this
        // folder and not closed wrote it, and the store list does not name
        // it. Its entries are lost already, so this bucket takes its place.
        match fs::remove_file(&path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        write_bucket_file(path, &self.open[at].bucket)?;
        self.index.insert(interval, id);
        self.buckets.push((id, interval));
        let empty = Bucket::new(self.bucket_capacity);
        let written = mem::replace(&mut self.open[at].bucket, empty);
        self.next_bucket_id += 1;
        Ok(Some(written))
    }

    /// The path of the file of the bucket `id`.
    fn bucket_path(&self, id: BucketId) -> PathBuf {
        self.folder.join(bucket_file_name(id))
    }
}

/// The range of an open bucket that owns every key.
fn every_key() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

/// Splits `range`, the range an open bucket owned, in two at the median of
/// the keys the bucket held. The two halves do not overlap and together
/// cover `range`. Returns `None` when all keys of the bucket are equal, or
/// when it holds none: then the range is not split.
///
/// With the keys in ascending order, the median is the key in the middle,
/// the upper one of the two when the number of keys is even. The upper half
/// starts at the median, so about half of the entries fall in each half.
/// When the median is the lowest key, the upper half starts at the next key
/// above it instead, so that the lower half is not left without a key.
fn split(range: Interval, bucket: &Bucket) -> Option<(Interval, Interval)> {
    let mut keys: Vec<u64> = bucket.entries().iter().map(|entry| entry.key()).collect();
    keys.sort_unstable();
    let lowest = *keys.first()?;
    let median = keys[keys.len() / 2];
    let start = if median > lowest {
        median
    } else {
        keys.into_iter().find(|&key| key > lowest)?
    };
    // The keys are in the range, so the start of the upper half is above
    // the low end of the range and not above its high end.
    let lower = Interval::new(range.low(), start - 1)?;
    let upper = Interval::new(start, range.high())?;
    Some((lower, upper))
}

/// The name of the file of the bucket `id`.
fn bucket_file_name(id: BucketId) -> String {
    format!("{BUCKET_FILE_PREFIX}{:06}", id.0)
}

/// Whether `name` is a temporary name this store uses: the temporary name
/// of the store list, or a name [`bucket_file_name`] gives, with the
/// temporary suffix at its end. A name with too few digits, with a zero
/// more than the padding needs, or with a number too large for an
/// identifier is not one: this store never writes it.
fn is_temporary_name(name: &str) -> bool {
    if name == store_list::TEMPORARY_FILE_NAME {
        return true;
    }
    name.strip_prefix(BUCKET_FILE_PREFIX)
        .and_then(|rest| rest.strip_suffix(BUCKET_FILE_TEMPORARY_SUFFIX))
        .and_then(|digits| digits.parse::<u64>().ok())
        .is_some_and(|id| {
            name == format!(
                "{}{BUCKET_FILE_TEMPORARY_SUFFIX}",
                bucket_file_name(BucketId(id))
            )
        })
}

/// Removes the temporary files a write that did not finish left in
/// `folder`: the files with a temporary name this store uses. Nothing else
/// is removed, and a folder with such a name is left alone.
fn remove_temporary_files(folder: &Path) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let is_temporary = entry.file_name().to_str().is_some_and(is_temporary_name);
        if is_temporary && entry.file_type()?.is_file() {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Forces `folder` itself to disk, so that the files created in it and
/// renamed in it keep their names after a power loss.
#[cfg(not(windows))]
fn sync_folder(folder: &Path) -> io::Result<()> {
    fs::File::open(folder)?.sync_all()
}

/// Does nothing: on Windows a folder cannot be forced to disk.
#[cfg(windows)]
fn sync_folder(_folder: &Path) -> io::Result<()> {
    Ok(())
}

/// Adds the entries of `bucket` whose keys are in `range` to `newest`, a
/// delete with `None` as its value. An entry replaces the one held for its
/// key only when its sequence number is higher.
fn collect_newest(
    newest: &mut BTreeMap<u64, (Option<Vec<u8>>, u64)>,
    bucket: &Bucket,
    range: &Interval,
) {
    for entry in bucket.entries() {
        if !range.contains(entry.key()) {
            continue;
        }
        let held = newest.get(&entry.key());
        if held.is_none_or(|&(_, sequence)| entry.sequence() > sequence) {
            let value = entry.value().map(<[u8]>::to_vec);
            newest.insert(entry.key(), (value, entry.sequence()));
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

    /// A store with one open bucket, which owns every key and is never
    /// split: the store as it was before it had several open buckets.
    fn open_with_capacity(folder: &tempfile::TempDir, bucket_capacity: usize) -> Store {
        open_with_buckets(folder, bucket_capacity, 1)
    }

    fn open_with_buckets(
        folder: &tempfile::TempDir,
        bucket_capacity: usize,
        max_open_buckets: usize,
    ) -> Store {
        let options = Options {
            bucket_capacity,
            max_open_buckets,
        };
        Store::open_with(folder.path(), options).expect("open the store")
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
            open_ranges: vec![range(0, u64::MAX)],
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
            open_ranges: vec![range(0, u64::MAX)],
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
        assert!(store.open[0].bucket.is_empty());
        assert_eq!(store.next_bucket_id, 3);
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
        assert_eq!(store.next_bucket_id, 4);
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
        assert_eq!(store.next_bucket_id, 3);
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
        bytes[8..12].copy_from_slice(&3u32.to_le_bytes());
        fs::write(&list, &bytes).expect("write the list");
        assert!(matches!(
            refused(&folder),
            Error::StoreList(crate::StoreListError::UnknownVersion(3))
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
        let options = Options {
            bucket_capacity: 0,
            ..Options::default()
        };
        let result = Store::open_with(folder.path(), options);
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
        assert!(store.open[0].bucket.is_empty());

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
            .map(|entry| entry.value().expect("a put").to_vec())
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
        assert_eq!(store.open[0].bucket.len(), 3);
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
        let newest = store.open[0].bucket.get(1).expect("an entry");
        assert_eq!((newest.value(), newest.sequence()), (Some(&b"new"[..]), 3));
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
        assert!(store.open[0].bucket.is_empty());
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
        assert_eq!(store.open[0].bucket.len(), 1);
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
        assert!(store.open[0].bucket.is_empty());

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
        assert_eq!(store.open[0].bucket.len(), 1);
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
        assert_eq!(store.open[0].bucket.len(), 1);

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

    /// The ranges the open buckets own, in the order the store keeps them.
    fn owned(store: &Store) -> Vec<Interval> {
        store.open.iter().map(|open| open.range).collect()
    }

    /// Fails unless the owned ranges cover every key, without overlap.
    fn assert_every_key_has_one_owner(store: &Store) {
        let ranges = owned(store);
        assert_eq!(ranges.first().expect("an open bucket").low(), 0);
        assert_eq!(ranges.last().expect("an open bucket").high(), u64::MAX);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].high() + 1, pair[1].low(), "{ranges:?}");
        }
    }

    /// A bucket with these keys, in this order.
    fn bucket_of(keys: &[u64]) -> Bucket {
        let mut bucket = Bucket::new(keys.len().max(1));
        for (position, &key) in keys.iter().enumerate() {
            bucket.insert(key, position as u64 + 1, b"v").expect("room");
        }
        bucket
    }

    #[test]
    fn a_new_store_has_one_open_bucket_that_owns_every_key() {
        let folder = folder();
        let store = open(&folder);
        assert_eq!(store.max_open_buckets, 16);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert_eq!(store.owner(0), 0);
        assert_eq!(store.owner(u64::MAX), 0);
    }

    #[test]
    fn a_limit_of_zero_open_buckets_is_refused() {
        let folder = folder();
        let options = Options {
            max_open_buckets: 0,
            ..Options::default()
        };
        let result = Store::open_with(folder.path(), options);
        assert!(matches!(result, Err(Error::ZeroMaxOpenBuckets)));
    }

    #[test]
    fn split_cuts_the_range_at_the_median_of_the_keys() {
        let all = range(0, u64::MAX);
        // An even number of keys: the upper of the two in the middle.
        assert_eq!(
            split(all, &bucket_of(&[40, 10, 30, 20])),
            Some((range(0, 29), range(30, u64::MAX)))
        );
        // An odd number of keys: the one in the middle.
        assert_eq!(
            split(range(5, 99), &bucket_of(&[50, 7, 9])),
            Some((range(5, 8), range(9, 99)))
        );
        // Keys at both ends of the range.
        assert_eq!(
            split(range(5, 6), &bucket_of(&[6, 5])),
            Some((range(5, 5), range(6, 6)))
        );
        assert_eq!(
            split(all, &bucket_of(&[u64::MAX, 0])),
            Some((range(0, u64::MAX - 1), range(u64::MAX, u64::MAX)))
        );
        // A key that is there several times counts every time.
        assert_eq!(
            split(all, &bucket_of(&[1, 8, 8, 8, 9])),
            Some((range(0, 7), range(8, u64::MAX)))
        );
    }

    #[test]
    fn split_starts_the_upper_half_above_a_median_that_is_the_lowest_key() {
        assert_eq!(
            split(range(0, 99), &bucket_of(&[3, 3, 7, 3, 9])),
            Some((range(0, 6), range(7, 99)))
        );
    }

    #[test]
    fn split_does_nothing_when_all_keys_are_equal() {
        let all = range(0, u64::MAX);
        assert_eq!(split(all, &bucket_of(&[7, 7, 7])), None);
        assert_eq!(split(all, &bucket_of(&[7])), None);
        assert_eq!(split(all, &bucket_of(&[0, 0])), None);
        assert_eq!(split(all, &bucket_of(&[])), None);
    }

    #[test]
    fn a_full_bucket_is_written_and_its_range_is_split_at_the_median() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 4, 3);
        for key in [40u64, 10, 30, 20] {
            store.put(key, b"value").expect("put");
        }
        // The file holds the bucket as before, and two empty buckets own
        // the halves.
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(
            entries_of(&folder, "bucket-000001"),
            [(40, 1), (10, 2), (30, 3), (20, 4)]
        );
        assert_eq!(owned(&store), [range(0, 29), range(30, u64::MAX)]);
        assert!(store.open.iter().all(|open| open.bucket.is_empty()));
        assert_eq!(store.next_bucket_id, 2);
    }

    #[test]
    fn a_key_goes_to_the_open_bucket_that_owns_it() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 4, 2);
        for key in [40u64, 10, 30, 20] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(owned(&store), [range(0, 29), range(30, u64::MAX)]);
        assert_eq!(store.owner(0), 0);
        assert_eq!(store.owner(29), 0);
        assert_eq!(store.owner(30), 1);
        assert_eq!(store.owner(u64::MAX), 1);

        for key in [29u64, 30, 0, u64::MAX, 5] {
            store.put(key, b"value").expect("put");
        }
        let keys_of = |at: usize| -> Vec<u64> {
            let entries = store.open[at].bucket.entries();
            entries.iter().map(|entry| entry.key()).collect()
        };
        assert_eq!(keys_of(0), [29, 0, 5]);
        assert_eq!(keys_of(1), [30, u64::MAX]);
        // Nothing was written: no bucket is full.
        assert_eq!(files(&folder), ["bucket-000001"]);

        // Each key is found in its bucket, and a scan reads both.
        for key in [29u64, 30, 0, u64::MAX, 5] {
            assert_eq!(store.get(key).expect("get"), Some(b"value".to_vec()));
        }
        let scanned = store.scan(range(0, u64::MAX)).expect("scan");
        let keys: Vec<u64> = scanned.iter().map(|(key, _)| *key).collect();
        assert_eq!(keys, [0, 5, 10, 20, 29, 30, 40, u64::MAX]);
        let scanned = store.scan(range(6, 30)).expect("scan");
        let keys: Vec<u64> = scanned.iter().map(|(key, _)| *key).collect();
        assert_eq!(keys, [10, 20, 29, 30]);
    }

    #[test]
    fn a_full_bucket_whose_keys_are_all_equal_is_not_split() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 3, 16);
        for _ in 0..3 {
            store.put(7, b"value").expect("put");
        }
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert!(store.open[0].bucket.is_empty());
        // The next full bucket has two keys, and is split.
        for key in [7u64, 7, 9] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(owned(&store), [range(0, 8), range(9, u64::MAX)]);
    }

    #[test]
    fn no_range_is_split_when_the_store_has_the_most_open_buckets() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 3);
        // Two splits, at 20 and at 40: three open buckets.
        for key in [10u64, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        let three = [range(0, 19), range(20, 39), range(40, u64::MAX)];
        assert_eq!(owned(&store), three);
        // Every bucket fills again and is written. No range changes.
        for key in [1u64, 2, 21, 22, 41, 42, 50, 60] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(files(&folder).len(), 6);
        assert_eq!(owned(&store), three);
        assert!(store.open.iter().all(|open| open.bucket.is_empty()));
    }

    #[test]
    fn with_one_open_bucket_no_range_is_ever_split() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 1);
        for key in [10u64, 20, 30, 40, 50] {
            store.put(key, b"value").expect("put");
            assert_eq!(owned(&store), [range(0, u64::MAX)]);
        }
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
    }

    #[test]
    fn the_owned_ranges_always_cover_every_key_without_overlap() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 3, 8);
        // Keys all over the key space, some of them several times, and the
        // two ends of it. The steps are odd, so the keys are well mixed.
        let mut key = 0u64;
        for put in 0..400u64 {
            key = match put % 50 {
                0 => 0,
                1 => u64::MAX,
                7..=9 => key,
                _ => key
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(put | 1),
            };
            store.put(key, b"value").expect("put");
            assert_every_key_has_one_owner(&store);
            assert!(store.open.len() <= 8);
            for open in &store.open {
                let entries = open.bucket.entries();
                assert!(entries.iter().all(|entry| open.range.contains(entry.key())));
            }
        }
        assert_eq!(store.open.len(), 8);
    }

    #[test]
    fn the_index_holds_the_range_of_the_keys_in_a_file_not_the_owned_range() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 2);
        store.put(10, b"a").expect("put");
        store.put(20, b"b").expect("put");
        assert_eq!(owned(&store), [range(0, 19), range(20, u64::MAX)]);
        // The first bucket owned every key, and the second owns 20 and up.
        store.put(50, b"c").expect("put");
        store.put(60, b"d").expect("put");
        assert_eq!(
            store.buckets,
            [(BucketId(1), range(10, 20)), (BucketId(2), range(50, 60))]
        );
        assert_eq!(store.index.search(&range(0, 9)), []);
        assert_eq!(store.index.search(&range(21, 49)), []);
        assert_eq!(store.index.search(&range(61, u64::MAX)), []);
        assert_eq!(
            store.index.search(&range(20, 50)),
            [BucketId(1), BucketId(2)]
        );
    }

    #[test]
    fn close_writes_every_open_bucket_that_holds_entries_and_the_owned_ranges() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 3);
        // Three open buckets, as above. The middle one stays empty.
        for key in [10u64, 20, 30, 40, 45, 5] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        store.close().expect("close");

        assert_eq!(
            files(&folder),
            [
                "bucket-000001",
                "bucket-000002",
                "bucket-000003",
                "bucket-000004",
                store_list::FILE_NAME
            ]
        );
        assert_eq!(entries_of(&folder, "bucket-000003"), [(5, 6)]);
        assert_eq!(entries_of(&folder, "bucket-000004"), [(45, 5)]);
        let list = read_store_list(folder.path()).expect("read the list");
        let expected = StoreList {
            buckets: vec![
                (BucketId(1), range(10, 20)),
                (BucketId(2), range(30, 40)),
                (BucketId(3), range(5, 5)),
                (BucketId(4), range(45, 45)),
            ],
            open_ranges: vec![range(0, 19), range(20, 39), range(40, u64::MAX)],
            next_bucket_id: 5,
            next_sequence: 7,
        };
        assert_eq!(list, Some(expected));
    }

    #[test]
    fn a_reopened_store_routes_keys_as_before() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 3);
        for key in [10u64, 20, 30, 40, 45, 5] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");

        let mut store = open_with_buckets(&folder, 2, 3);
        let three = [range(0, 19), range(20, 39), range(40, u64::MAX)];
        assert_eq!(owned(&store), three);
        assert!(store.open.iter().all(|open| open.bucket.is_empty()));
        store.put(25, b"value").expect("put");
        store.put(19, b"value").expect("put");
        assert_eq!(store.open[0].bucket.len(), 1);
        assert_eq!(store.open[1].bucket.len(), 1);
        assert_eq!(store.open[2].bucket.len(), 0);
        // At the limit a full bucket is written and no range is split.
        store.put(39, b"value").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000005"), [(25, 7), (39, 9)]);
        assert_eq!(owned(&store), three);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 9);
    }

    #[test]
    fn a_store_reopened_with_a_lower_limit_keeps_its_ranges_and_splits_no_more() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 3);
        for key in [10u64, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");

        let mut store = open_with_buckets(&folder, 2, 1);
        let three = [range(0, 19), range(20, 39), range(40, u64::MAX)];
        assert_eq!(owned(&store), three);
        store.put(1, b"value").expect("put");
        store.put(9, b"value").expect("put");
        assert_eq!(owned(&store), three);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 6);
    }

    #[test]
    fn a_store_reopened_with_a_higher_limit_goes_on_splitting() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 2, 1);
        store.put(10, b"value").expect("put");
        store.put(20, b"value").expect("put");
        store.close().expect("close");

        let mut store = open_with_buckets(&folder, 2, 2);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        store.put(30, b"value").expect("put");
        store.put(40, b"value").expect("put");
        assert_eq!(owned(&store), [range(0, 39), range(40, u64::MAX)]);
    }

    #[test]
    fn a_list_written_before_the_owned_ranges_opens_as_one_open_bucket() {
        let folder = folder();
        closed_store(&folder);
        // The list of the closed store in the format of version 1: the
        // version is 1, and the checksum follows the bucket files. The
        // store has one owned range: its number and the range are 24 bytes.
        let list = folder.path().join(store_list::FILE_NAME);
        let bytes = fs::read(&list).expect("read the list");
        let mut old = bytes[..bytes.len() - 24 - 4].to_vec();
        old[8..12].copy_from_slice(&1u32.to_le_bytes());
        let checksum = pli_engine::crc32(&old);
        old.extend_from_slice(&checksum.to_le_bytes());
        fs::write(&list, &old).expect("write the list");

        let mut store = open_with_buckets(&folder, 2, 16);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert_eq!(store.next_bucket_id, 3);
        assert_eq!(store.last_sequence, 3);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(10, "v10"), (20, "v20"), (30, "v30")])
        );
        // The store works on, and its next close writes the ranges.
        store.put(40, b"v40").expect("put");
        store.put(50, b"v50").expect("put");
        assert_eq!(owned(&store), [range(0, 49), range(50, u64::MAX)]);
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(owned(&store), [range(0, 49), range(50, u64::MAX)]);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 5);
    }

    #[test]
    fn counts_are_the_files_read_by_get_and_by_scan_and_the_files_on_disk() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        let counts = |store: &Store| {
            let counts = store.counts();
            (
                counts.files_read_by_get,
                counts.files_read_by_scan,
                counts.bucket_files,
            )
        };
        assert_eq!(counts(&store), (0, 0, 0));
        // bucket-000001 holds 10 to 20, bucket-000002 holds 20 to 40, and 25
        // is in memory.
        for key in [10u64, 20, 20, 40, 25] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(counts(&store), (0, 0, 2));

        // A key in no file, in one file, in two files, and in memory only
        // but inside the range of a file.
        store.get(50).expect("get");
        assert_eq!(counts(&store), (0, 0, 2));
        store.get(10).expect("get");
        assert_eq!(counts(&store), (1, 0, 2));
        store.get(20).expect("get");
        assert_eq!(counts(&store), (3, 0, 2));
        store.get(25).expect("get");
        assert_eq!(counts(&store), (4, 0, 2));

        // A scan of no file, of one file and of both.
        store.scan(range(41, 99)).expect("scan");
        assert_eq!(counts(&store), (4, 0, 2));
        store.scan(range(0, 15)).expect("scan");
        assert_eq!(counts(&store), (4, 1, 2));
        store.scan(range(0, u64::MAX)).expect("scan");
        assert_eq!(counts(&store), (4, 3, 2));

        // Close writes the open bucket. A reopened store starts its counts
        // of files read again, and knows its files on disk.
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(counts(&store), (0, 0, 3));
        store.get(25).expect("get");
        assert_eq!(counts(&store), (2, 0, 3));
    }

    /// Whether every entry of a bucket file is a delete, in arrival order.
    fn deletes_of(folder: &tempfile::TempDir, name: &str) -> Vec<bool> {
        read_bucket_file(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .map(|entry| entry.is_delete())
            .collect()
    }

    #[test]
    fn a_delete_gets_the_next_sequence_number_and_goes_into_the_owning_bucket() {
        let folder = folder();
        let mut store = open_with_buckets(&folder, 4, 2);
        // Four puts fill the first bucket, and its range is split at 30.
        for key in [10u64, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(store.open.len(), 2);
        assert_eq!(store.open[1].range.low(), 30);

        store.delete(40).expect("delete");
        store.delete(10).expect("delete");
        assert_eq!(store.last_sequence, 6);
        let lower = store.open[0].bucket.entries();
        assert_eq!(lower.len(), 1);
        assert_eq!((lower[0].key(), lower[0].sequence()), (10, 6));
        assert!(lower[0].is_delete());
        let upper = store.open[1].bucket.entries();
        assert_eq!(upper.len(), 1);
        assert_eq!((upper[0].key(), upper[0].sequence()), (40, 5));
        assert!(upper[0].is_delete());

        // A put after the deletes goes on with the sequence numbers.
        store.put(10, b"again").expect("put");
        assert_eq!(store.open[0].bucket.entries()[1].sequence(), 7);
    }

    #[test]
    fn a_delete_fills_and_flushes_the_bucket_and_changes_no_file() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        let first = std::fs::read(folder.path().join("bucket-000001")).expect("read");

        // The delete of a key in a file goes into the open bucket.
        store.delete(1).expect("delete");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(store.open[0].bucket.len(), 1);
        assert_eq!(store.get(1).expect("get"), None);

        // A second delete fills the bucket, and it is written.
        store.delete(7).expect("delete");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert!(store.open[0].bucket.is_empty());
        assert_eq!(entries_of(&folder, "bucket-000002"), [(1, 3), (7, 4)]);
        assert_eq!(deletes_of(&folder, "bucket-000002"), [true, true]);
        assert_eq!(deletes_of(&folder, "bucket-000001"), [false, false]);
        // The range of the deleted keys is in the index.
        assert_eq!(store.buckets[1].1, range(1, 7));

        // The file with the old value is as it was.
        let after = std::fs::read(folder.path().join("bucket-000001")).expect("read");
        assert_eq!(after, first);
        assert_eq!(store.get(1).expect("get"), None);
        assert_eq!(store.get(2).expect("get"), Some(b"two".to_vec()));
        assert_eq!(store.get(7).expect("get"), None);
    }

    #[test]
    fn a_deleted_key_is_gone_wherever_the_put_and_the_delete_are() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 3);
        let all = range(0, u64::MAX);

        // Put and delete are both in the open bucket.
        store.put(1, b"one").expect("put");
        store.delete(1).expect("delete");
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(store.get(1).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), []);

        // Put and delete are in the same file.
        store.put(2, b"two").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(store.get(1).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), [(2, b"two".to_vec())]);

        // The put is in a file, the delete in the open bucket.
        store.delete(2).expect("delete");
        assert_eq!(store.open[0].bucket.len(), 1);
        assert_eq!(store.get(2).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), []);

        // The put and the delete are in different files.
        store.put(3, b"three").expect("put");
        store.put(4, b"four").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert!(store.open[0].bucket.is_empty());
        assert_eq!(store.get(2).expect("get"), None);
        assert_eq!(
            store.scan(all).expect("scan"),
            [(3, b"three".to_vec()), (4, b"four".to_vec())]
        );

        // The delete is in a file, a newer put in the open bucket.
        store.put(2, b"two again").expect("put");
        assert_eq!(store.get(2).expect("get"), Some(b"two again".to_vec()));
        assert_eq!(store.scan(range(2, 2)).expect("scan").len(), 1);

        // After close and open all entries are in files.
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.get(1).expect("get"), None);
        assert_eq!(store.get(2).expect("get"), Some(b"two again".to_vec()));
        assert_eq!(
            store.scan(all).expect("scan"),
            [
                (2, b"two again".to_vec()),
                (3, b"three".to_vec()),
                (4, b"four".to_vec())
            ]
        );
    }

    #[test]
    fn deleting_a_key_never_put_or_twice_is_not_an_error_and_adds_an_entry() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 8);
        store.delete(5).expect("delete a key that was never put");
        store.put(6, b"six").expect("put");
        store.delete(6).expect("delete");
        store.delete(6).expect("delete again");
        assert_eq!(store.open[0].bucket.len(), 4);
        assert_eq!(store.last_sequence, 4);
        assert_eq!(store.get(5).expect("get"), None);
        assert_eq!(store.get(6).expect("get"), None);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), []);
    }

    #[test]
    fn a_bucket_of_deletes_only_is_written_on_close_and_read_after_open() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.delete(2).expect("delete");
        store.close().expect("close");
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", store_list::FILE_NAME]
        );
        assert_eq!(deletes_of(&folder, "bucket-000002"), [true]);

        let mut store = open(&folder);
        assert_eq!(store.get(2).expect("get"), None);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            [(1, b"one".to_vec())]
        );
        // The sequence numbers go on after the delete.
        store.put(2, b"two again").expect("put");
        assert_eq!(store.last_sequence, 4);
        assert_eq!(store.get(2).expect("get"), Some(b"two again".to_vec()));
    }

    #[test]
    fn a_bucket_file_is_written_under_its_real_name_and_no_temporary_name_stays() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 1);
        store.put(1, b"one").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        store.put(2, b"two").expect("put");
        store.close().expect("close");
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", store_list::FILE_NAME]
        );
    }

    #[test]
    fn only_the_temporary_names_of_this_store_are_temporary_names() {
        for name in [
            "store-list.tmp",
            "bucket-000001.tmp",
            "bucket-123456789.tmp",
        ] {
            assert!(is_temporary_name(name), "{name}");
        }
        for name in [
            "store-list",
            "bucket-000001",
            "bucket-.tmp",
            "bucket-00000x.tmp",
            "bucket-1.tmp",
            "bucket-00001.tmp",
            "bucket-0000001.tmp",
            "bucket-0123456789.tmp",
            "bucket-+00001.tmp",
            "bucket-99999999999999999999999.tmp",
            "bucket-000001.tmp.tmp",
            "bucket-000001.tmp2",
            "other-000001.tmp",
            "store-list.tmp.old",
            "notes.tmp",
            ".tmp",
        ] {
            assert!(!is_temporary_name(name), "{name}");
        }
    }

    #[test]
    fn open_removes_leftover_temporary_files_and_nothing_else() {
        let folder = folder();
        closed_store(&folder);
        let before = contents(&folder);
        for name in ["store-list.tmp", "bucket-000002.tmp", "bucket-000003.tmp"] {
            fs::write(folder.path().join(name), b"half").expect("a leftover");
        }
        // Names close to the temporary names, which this store never uses.
        let not_ours = [
            "notes.tmp",
            "bucket-1.tmp",
            "bucket-0000001.tmp",
            "bucket-99999999999999999999999.tmp",
        ];
        for name in not_ours {
            fs::write(folder.path().join(name), b"mine").expect("write a file");
        }
        fs::create_dir(folder.path().join("bucket-000009.tmp")).expect("create a folder");

        let store = open(&folder);
        let mut expected = before;
        for name in not_ours {
            expected.push((name.to_string(), b"mine".to_vec()));
        }
        expected.sort();
        let mut names: Vec<String> = expected.iter().map(|(name, _)| name.clone()).collect();
        names.push("bucket-000009.tmp".to_string());
        names.sort();
        assert_eq!(files(&folder), names);
        fs::remove_dir(folder.path().join("bucket-000009.tmp")).expect("remove the folder");
        assert_eq!(contents(&folder), expected);
        assert_eq!(store.get(10).expect("get"), Some(b"v10".to_vec()));
    }

    #[test]
    fn open_of_a_folder_with_leftover_temporary_files_only_gives_a_new_store() {
        // A store that crashed while it wrote its first bucket file.
        let folder = folder();
        fs::write(folder.path().join("bucket-000001.tmp"), b"half").expect("a leftover");
        let mut store = open_with_capacity(&folder, 1);
        assert_eq!(files(&folder), [] as [&str; 0]);
        store.put(1, b"one").expect("put");
        assert_eq!(store.get(1).expect("get"), Some(b"one".to_vec()));
    }

    #[test]
    fn open_that_fails_keeps_the_leftover_temporary_files() {
        let folder = folder();
        closed_store(&folder);
        fs::write(folder.path().join("bucket-000002.tmp"), b"half").expect("a leftover");
        fs::remove_file(folder.path().join(store_list::FILE_NAME)).expect("remove the list");
        assert!(matches!(refused(&folder), Error::MissingList));
    }

    #[test]
    fn a_leftover_temporary_file_does_not_stop_the_write_of_its_bucket_file() {
        let folder = folder();
        let mut store = open_with_capacity(&folder, 1);
        // Left after the store was opened, so `open` did not remove it.
        fs::write(folder.path().join("bucket-000001.tmp"), b"half").expect("a leftover");
        fs::write(folder.path().join("store-list.tmp"), b"half").expect("a leftover");
        store.put(1, b"one").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "store-list.tmp"]);
        assert_eq!(entries_of(&folder, "bucket-000001"), [(1, 1)]);
        store.close().expect("close");
        assert_eq!(files(&folder), ["bucket-000001", store_list::FILE_NAME]);
    }

    #[test]
    fn close_forces_the_bucket_files_written_since_open_and_no_older_one() {
        // A file that is gone cannot be forced to disk, so `close` fails
        // exactly when it forces a file that was removed.
        let folder = folder();
        closed_store(&folder);
        let mut store = open_with_capacity(&folder, 1);
        assert!(store.written_since_open().is_empty());
        store.put(40, b"forty").expect("put");
        store.put(50, b"fifty").expect("put");
        assert_eq!(
            store.written_since_open(),
            [
                folder.path().join("bucket-000003"),
                folder.path().join("bucket-000004")
            ]
        );
        // An older file is not touched by `close`.
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove a file");
        store.close().expect("close");

        let folder = self::folder();
        closed_store(&folder);
        let mut store = open_with_capacity(&folder, 1);
        store.put(60, b"sixty").expect("put");
        fs::remove_file(folder.path().join("bucket-000003")).expect("remove a file");
        assert!(matches!(store.close(), Err(Error::Io(_))));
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
