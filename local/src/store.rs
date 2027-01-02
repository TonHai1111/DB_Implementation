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
//! open buckets and the bucket files the index names for the range. A
//! search for the nearest keys, in a store whose keys are numbers, reads
//! the open buckets around the key and the bucket files in the order the
//! index gives them nearest first, and stops as soon as no file it has not
//! read can hold a nearer key.
//!
//! # Several threads
//!
//! One store can be shared between threads, and any number of them may
//! write. A put or a delete first gets into the line of the store, which
//! is the order the store took the writes in. One thread at a time works
//! for the line: it takes every write that waits there, its own among
//! them, as one group, and holds the writer lock while it adds the records
//! of the group to the log with one write to the file, forces the log to
//! disk once with [`Options::sync_writes`], and applies the records to the
//! memory in their order. Then it hands every other thread of the group
//! its result. The writes that got into the line in the meantime are the
//! next group, which one of their threads takes.
//!
//! What reads need is behind a second lock, the lock of the state: the open
//! buckets, the index and the list of the bucket files. A read holds it
//! only while it copies from memory, and a write only while it changes the
//! memory, so neither waits for the other's work on files, and a read
//! never waits for the line. The section on threads at [`Store`] says what
//! a caller can rely on.
//!
//! # The log and the save points
//!
//! The folder holds one more file, the log, written with the log of
//! `pli-engine`. A put or a delete first adds its record to the log, with
//! one write to the file, and only then changes the store in memory. So a
//! store whose program ends without a close has lost nothing that a put or
//! a delete had confirmed: [`Store::open`] reads the log and applies its
//! records again.
//!
//! A save point makes the folder complete without the log: every open
//! bucket that holds entries is written as a bucket file, the bucket files
//! written since the last save point are forced to disk, the state of the
//! store is written into the folder as the store list and forced to disk,
//! and then the log is started again, empty. The list holds every bucket
//! file with its key range, the starts of the open buckets, the next
//! bucket id and the next sequence number. Its format is described in
//! `store_list.rs`. [`Store::close`] is a save point, and the store makes
//! one by itself when the log has grown past [`Options::max_log_bytes`].
//!
//! The list is written only at a save point. When a full bucket is flushed,
//! the entries of the other open buckets are still in memory only, so the
//! log cannot be cut at a flush. Between two save points the folder
//! therefore holds bucket files that the list does not name. Their entries
//! are all in the log. `open` removes those files and writes them again
//! from the log.
//!
//! # The files in the folder, and their temporary names
//!
//! ```text
//! real name        temporary name       what
//! bucket-000001    bucket-000001.tmp    the bucket file of the bucket 1
//! store-list       store-list.tmp       the list of the store's state
//! store-log        none                 the log
//! lock             none                 the lock file: it holds no data
//! ```
//!
//! The log is not written under a temporary name: records are added to its
//! end, and a record that is cut short is found by its checksum.
//!
//! # One program per folder: the file `lock`
//!
//! Two stores that are open on one folder at the same time would damage it,
//! so a store holds a lock on its folder from [`Store::open`] on: an
//! exclusive lock of the operating system on the file `lock` in the folder,
//! taken with `File::try_lock` of the standard library. `open` creates the
//! file when it is missing and takes the lock before it reads, removes or
//! writes anything else in the folder. When a store is open on the folder,
//! in this program or in another, `open` does not wait: it fails at once
//! with [`Error::InUse`], and has changed nothing in the folder.
//!
//! The lock is released when the store is closed or dropped, and by the
//! operating system when the program ends in any way, a crash included. So
//! no lock is ever left behind, and the file says nothing by being there.
//! The file `lock` holds no data: it is empty, nothing is ever written to
//! it, and nothing is read from it. It is never removed: a store that
//! removed it could take it away from under a store that had just locked
//! it. On Windows the file cannot be read by others while a store holds
//! the lock.
//!
//! The name of a bucket file is `bucket-` and the bucket id in decimal
//! digits, at least six of them. Its temporary name is that name with
//! `.tmp` at the end. Every file is written under its temporary name, in
//! the store's folder, and renamed to its real name when it is complete, so
//! a crash never leaves a half-written file under a real name. It can leave
//! a file under a temporary name. [`Store::open`] removes the files with
//! these temporary names, and no other file.

use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use pli_engine::{
    read_bucket_file, read_bucket_file_key_type, read_log, write_bucket_file, Bucket,
    BucketFileError, BucketId, Entry, Interval, IntervalIndex, Key, KeyType, LogError, LogRecord,
    LogWriter, NumberKey, OpenBuckets, BUCKET_FILE_TEMPORARY_SUFFIX,
};

use crate::store_list::{self, read_store_list, write_store_list, StoreList};
use crate::{Error, Options, StoreListError};

/// What the name of every bucket file starts with. The bucket id follows.
pub(crate) const BUCKET_FILE_PREFIX: &str = "bucket-";

/// The name of the log in the store's folder.
pub(crate) const LOG_FILE_NAME: &str = "store-log";

/// The name of the lock file in the store's folder.
const LOCK_FILE_NAME: &str = "lock";

/// Counts of a store since it was opened, from [`Store::counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// The bucket files read by [`Store::get`] since the store was opened.
    /// A file counts once for every time it is read.
    pub files_read_by_get: u64,
    /// The bucket files read by [`Store::scan`] since the store was opened.
    /// A file counts once for every time it is read.
    pub files_read_by_scan: u64,
    /// The bucket files read by [`Store::nearest`] since the store was
    /// opened. A file counts once for every time it is read.
    pub files_read_by_nearest: u64,
    /// The bucket files of the store on disk now.
    pub bucket_files: u64,
    /// The records of the log that [`Store::open`] applied: the puts and
    /// deletes that were in the log and not yet in the list of the store's
    /// state. It is 0 for a new store and for one that was closed.
    pub log_records_applied: u64,
    /// The times the log was written to for a put or a delete since the
    /// store was opened: one write to the file adds the records of every
    /// put and delete that waited together. With one thread it is the
    /// number of puts and deletes whose record went into the log. With
    /// several threads that write at once it is at most that number, and
    /// lower when writes waited together. A write that failed is not
    /// counted, and neither is what a save point does to the log.
    pub log_written_to: u64,
    /// The times the log was forced to disk for a write, a put or a delete,
    /// since the store was opened. With [`Options::sync_writes`] off it
    /// stays 0. With it on, the log is forced once after every write to it
    /// that [`Counts::log_written_to`] counts: with one thread that is the
    /// number of puts and deletes that returned without an error, and with
    /// several threads that write at once it is at most that number. The
    /// forcing of a save point is not counted.
    pub log_forced_to_disk: u64,
}

/// What a store holds now, from [`Store::stats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// The bucket files of the store on disk.
    pub bucket_files: u64,
    /// The bytes of every file in the store's folder, added up: the bucket
    /// files, the list of the store's state and the log.
    pub bytes_on_disk: u64,
    /// The open buckets: the parts the store splits its key space into.
    pub open_buckets: u64,
    /// The entries, puts and deletes, that wait in the open buckets in
    /// memory and are in no bucket file yet. They are all in the log.
    pub entries_in_memory: u64,
    /// The size of the log file in bytes, its header included.
    pub log_bytes: u64,
    /// The sequence number the next put or delete gets.
    pub next_sequence: u64,
}

/// A key-value store opened on a folder. Keys are of the type `K`, values
/// are bytes.
///
/// # The key type
///
/// `K` is one of the four key types, the types that are a [`Key`]: `u64`,
/// `i64`, [`FloatKey`](pli_engine::FloatKey) for floating-point numbers, and
/// `String` for text. `Store` alone, where a type is written, is
/// `Store<u64>`. Where a store is opened, name the type, as in
/// `Store::<String>::open(folder)`, unless the keys that are put say it.
///
/// A new store gets the key type of the `Store` that made it: its log, its
/// store list and its bucket files are written with that key type, and each
/// of the three files names it. A store keeps its key type. Opening its
/// folder with another is refused with [`Error::WrongKeyType`], and nothing
/// in the folder is changed. Everything else is the same for every key
/// type.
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
/// A put or a delete that returned without an error is in the log of the
/// store, and it survives the program ending in any way: a crash, a kill, or
/// a store that is dropped without [`Store::close`]. [`Store::open`] on the
/// folder applies the records of the log again and gives the data back.
///
/// Without [`Options::sync_writes`], the record has been handed to the
/// operating system, but it has not been forced to disk. So a power cut, or
/// a crash of the operating system, can still lose the last writes. With
/// [`Options::sync_writes`], a put or a delete returns only after the log
/// has been forced to disk with its record, so a confirmed write survives a
/// power cut too. That is slower: see the table at the option.
///
/// Data is safe from a power cut under both settings after a save point:
/// [`Store::close`], or the save point the store makes by itself when the
/// log has grown past [`Options::max_log_bytes`]. A save point writes the
/// open buckets and the list of the store's state into the folder and
/// forces them to disk.
///
/// When a put or a delete returns an error because its record could not be
/// added to the log, nothing was written and the store is unchanged. When
/// it returns an error after that, because the log could not be forced to
/// disk, or a full bucket or a save point could not be written, its record
/// is in the log and the entry is in the store. A write whose forcing
/// failed is not confirmed: it may not survive a power cut.
///
/// After a forcing that failed, the log on disk may have a hole where that
/// record is, and a record after a hole is lost with it. So the store then
/// refuses every later put and delete with [`Error::LogNotForced`], until
/// the store is closed, which is a save point, or opened again. For the
/// same reason [`Store::open`] with [`Options::sync_writes`] does not build
/// on a log that an earlier store left: it makes a save point when the log
/// held a record, before any new write is confirmed.
///
/// With [`Options::sync_writes`], [`Store::open`] also forces the folder of
/// the store to disk, which is what makes the name of a new log file last,
/// and, when it created the folder, the folder above it. On Windows a
/// folder cannot be forced to disk, and this is left out there.
///
/// No bucket file and no list is ever half-written under its real name:
/// each is written under a temporary name and renamed when it is complete.
/// The log is added to at its end, and a record that a crash cut short is
/// found by its checksum and left out. It was never confirmed.
///
/// # Threads
///
/// One store can be used by several threads at the same time. `Store` is
/// `Send` and `Sync`, and [`Store::put`], [`Store::delete`], [`Store::get`],
/// [`Store::scan`], [`Store::nearest`], [`Store::counts`] and
/// [`Store::stats`] all take
/// `&self`: share the store by reference, with `std::thread::scope`, or put
/// it into an `Arc`. Only the standard library is used for this.
/// [`Store::close`] takes the store itself, so it can only be called when
/// no other thread uses the store any more.
///
/// **Reads while another thread writes.** Any number of threads may call
/// `get`, `scan`, `nearest` and `counts` while others call `put` and
/// `delete`.
///
/// **Any number of threads may write.** Any number of threads may call
/// `put` and `delete` at the same time. The store lines the writes up and
/// applies them one at a time, never two in parallel. Each write gets its
/// own sequence number, and the order of the sequence numbers is the order
/// of the records in the log, the order in which the writes are applied in
/// memory, and the order after the store was opened again.
///
/// **The order of the writes.** The writes of one thread keep their order:
/// a write that a thread makes after another of its writes has returned
/// comes after it. Between threads the order is the one in which the store
/// took the writes, and nothing else is promised about it. When two threads
/// put the same key at the same time, either put can be the later one. The
/// later one is what `get` returns from then on, also after the store was
/// opened again.
///
/// **Writes that wait together go into the log together.** While one write
/// is being added to the log, the writes of the other threads wait in line.
/// When the log is free again, the records of all that wait are added to
/// it with one write to the file, and with [`Options::sync_writes`] the
/// log is forced to disk once for all of them. That is what keeps the store
/// fast with many writers, above all with that option: the threads share
/// the forcings. [`Counts::log_written_to`] and
/// [`Counts::log_forced_to_disk`] count these writes and forcings. There is
/// one limit: a group never holds more writes for one open bucket than the
/// bucket has room for, so that a full bucket is always written to disk
/// before the log takes another record for it. The writes behind that
/// point are the next group.
///
/// **A write returns when it is done itself.** A put or a delete returns
/// only when its own record is in the log, forced to disk with
/// [`Options::sync_writes`], and applied to the store, exactly as with one
/// thread. A write that failed returns its error to its own caller. When
/// the write of a group to the log fails, each write of the group is added
/// again alone, so a write only fails when its own record cannot be
/// written. When the forcing of a group fails, no write of the group is
/// confirmed, and each of them returns the error.
///
/// **A read sees one moment.** A `get`, a `scan` or a `nearest` returns
/// what the store held at one moment between the start of the call and its
/// return. It never sees half of a write. A scan never mixes two moments: with the
/// writes `1, 2, 3, ...` in the order they were applied, a scan returns
/// exactly what the first `m` writes give, for some `m`, in its range. A
/// write that had returned before the read started is always in it. A
/// thread that reads twice never sees an older store the second time.
///
/// **A reader does not hold up the writer while it reads bucket files.**
/// A read keeps the store's lock only for as long as it takes to copy what
/// it needs from memory: the entries of its key or its range in the open
/// buckets, and the names of the bucket files the index gives for it, or,
/// for a `nearest`, the index as it is at that moment. Then it lets the
/// lock go and reads those files. That is safe, because a
/// bucket file is complete before the index names it and is never changed
/// or removed while the store is open. Readers do not hold up each other
/// either.
///
/// **A writer does not hold up the readers while it writes to disk.** The
/// record is added to the log, and forced to disk with
/// [`Options::sync_writes`], before the store's memory is touched. A full
/// bucket is written to its file while it is still in memory. The memory is
/// locked against readers only for the moments in which an entry is added,
/// a written bucket is replaced by its file in the index, and a range is
/// split.
///
/// **Flushes, splits and save points happen while readers are at work.**
/// A full bucket leaves the memory and enters the index in one step, so a
/// reader finds each entry in the open bucket or in the file. The split of
/// a range only changes which empty bucket takes a key. A save point writes
/// the open buckets in the same way, one after the other, and a reader that
/// meets it between two of them still sees every entry.
///
/// [`Store::stats`] is the exception among the reads: it waits for a write
/// in progress, so that its numbers belong together.
///
/// If a thread panics inside a put or a delete, the write may be half
/// applied. Every later put, delete, `stats` and `close` on the store then
/// panics too, and so does a put or a delete that waited in line at that
/// moment, and a read when the panic came while the memory was being
/// changed. Drop the store and open it again to go on.
#[derive(Debug)]
pub struct Store<K: Key = u64> {
    folder: PathBuf,
    /// The size of the log, in bytes, past which the store makes a save
    /// point.
    max_log_bytes: u64,
    /// Whether a put or a delete forces the log to disk before it returns.
    sync_writes: bool,
    /// The puts and deletes that wait to be written, in the order the
    /// store took them, and the results of the ones that are done. This
    /// lock is held only for moments, never across a write to a file, and
    /// never while another lock of the store is taken.
    line: Mutex<Line<K>>,
    /// Wakes the threads that wait in the line when a group is done.
    line_moved: Condvar,
    /// What only a write uses, the log first of all. The thread that writes
    /// a group of the line holds this lock from start to end, and so does a
    /// save point, so one write is applied at a time. It is taken before
    /// the lock on `state`, never after it.
    writer: Mutex<Writer<K>>,
    /// What a read copies from. A read holds this lock only while it
    /// copies, and a write only while it changes the memory: neither holds
    /// it across a write to a file, and a read does not hold it while it
    /// reads one.
    state: RwLock<State<K>>,
    /// The times the log was written to for a put or a delete.
    log_written_to: AtomicU64,
    /// The times the log was forced to disk for a put or a delete.
    log_forced_to_disk: AtomicU64,
    /// The bucket files `get` has read since the store was opened.
    files_read_by_get: AtomicU64,
    /// The bucket files `scan` has read since the store was opened.
    files_read_by_scan: AtomicU64,
    /// The bucket files read by `nearest` since the store was opened.
    files_read_by_nearest: AtomicU64,
    /// The lock this store holds on its folder. It is released when the
    /// store is dropped. It is the last field, so it is dropped last.
    _lock: FolderLock,
}

/// The line of a store: the puts and deletes of all threads, from the
/// moment a thread calls until it has its result. It is behind the store's
/// lock of the line.
#[derive(Debug)]
struct Line<K: Key> {
    /// The writes that no thread has taken yet, in the order the store took
    /// them, each with its ticket. The sequence number of a record is 0
    /// here: it gets its number when it is written.
    waiting: Vec<(u64, LogRecord<K>)>,
    /// The results of the writes that another thread wrote, by ticket, until
    /// the threads that wait for them take them.
    done: BTreeMap<u64, Result<(), Error>>,
    /// The ticket the next write gets. It only tells the writes in the line
    /// apart.
    next_ticket: u64,
    /// Whether a thread is writing a group now. The others wait.
    writing: bool,
    /// Whether a thread panicked while it wrote a group. The writes of the
    /// group may be half applied, and no write is taken any more.
    panicked: bool,
}

/// Held by the thread that writes a group, while it writes it. When the
/// write of the group panics, this is dropped and tells the line, so that
/// the threads that wait there panic too and do not wait for ever. When the
/// group is written, the thread forgets this instead of dropping it: a
/// thread may write while it is already unwinding from a panic of its own,
/// so `thread::panicking` does not tell whether the write panicked.
struct WritingGroup<'a, K: Key>(&'a Store<K>);

impl<K: Key> Drop for WritingGroup<'_, K> {
    fn drop(&mut self) {
        let mut line = match self.0.line.lock() {
            Ok(line) => line,
            Err(poisoned) => poisoned.into_inner(),
        };
        line.panicked = true;
        drop(line);
        self.0.line_moved.notify_all();
    }
}

/// The part of a store that only a write uses. It is behind the store's
/// writer lock.
#[derive(Debug)]
struct Writer<K: Key> {
    /// The log. Every put and delete is added to it before it changes the
    /// store in memory.
    log: LogWriter<K>,
    /// The number of bucket files the store had at its last save point, or
    /// when it was opened. The files in `State::buckets` after them were
    /// written since then, and the next save point forces those to disk.
    buckets_at_save_point: usize,
    /// Whether a forcing of the log for a write failed since the last save
    /// point. The log on disk may then have a hole, so no later write is
    /// taken until a save point has made the folder complete without it.
    log_not_forced: bool,
    /// Makes the next write to the log fail, like a disk that is full.
    #[cfg(test)]
    fail_next_log_write: bool,
    /// Makes the next forcing of the log for a write fail.
    #[cfg(test)]
    fail_next_log_sync: bool,
    /// Makes every write to the log fail that holds a record of this key.
    #[cfg(test)]
    fail_log_writes_with_key: Option<K>,
    /// Makes every forcing of the log fail that follows a write to the log
    /// with a record of this key.
    #[cfg(test)]
    fail_log_syncs_with_key: Option<K>,
    /// Holds the next write to the log in the middle: the write tells the
    /// test that it is there, and goes on when the test says so.
    #[cfg(test)]
    hold_next_log_write: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
}

/// The part of a store that reads copy from. It is behind the store's
/// state lock, and it only changes while the writer lock is held too.
///
/// At every moment the lock is free, the open buckets and the bucket files
/// in the index together hold exactly the writes up to `last_sequence`,
/// each entry once or, for a moment after a bucket is written, in the file
/// and not yet in the index. A bucket file is complete on disk before the
/// index names it, and it is never changed or removed after that.
#[derive(Debug)]
struct State<K: Key> {
    /// The buckets in memory that new entries go into, in ascending order of
    /// the ranges they own. The ranges do not overlap and together cover
    /// every key, so there is always at least one open bucket. They are
    /// kept, a key is sent to its owner and a range is split by the
    /// `OpenBuckets` of `pli-engine`.
    open: OpenBuckets<K>,
    /// The id the next bucket file gets. The first is 1.
    next_bucket_id: u64,
    /// The key ranges of the bucket files. It is shared with the searches
    /// for the nearest keys that are reading bucket files at the moment:
    /// each of them keeps the index as it was when the search took its
    /// view, and works through it without the lock. While such a search
    /// holds the index, a new bucket file goes into a copy of it, which
    /// takes the place of this one.
    index: Arc<IntervalIndex<K>>,
    /// Every bucket file with its key range, in ascending order of id. This
    /// is what the store list is written from.
    buckets: Vec<(BucketId, Interval<K>)>,
    /// The sequence number of the last entry, a put or a delete. The first
    /// entry gets 1.
    last_sequence: u64,
    /// The records of the log that `open` applied.
    log_records_applied: u64,
}

/// What a `get` or a `scan` copied from the store's memory at one moment:
/// all it needs to give its answer for that moment without the lock.
struct Snapshot<K: Key> {
    /// For every key of the range with an entry in an open bucket, the
    /// value of its newest entry there, `None` for a delete, and the
    /// sequence number of that entry.
    newest: Newest<K>,
    /// The bucket files the index named for the range.
    files: Vec<BucketId>,
}

/// What a `nearest` copied from the store's memory at one moment: all it
/// needs to give its answer for that moment without the lock.
struct NearestSnapshot<K: Key> {
    /// The newest entry of every key in the open buckets that can matter
    /// for the answer, as in a [`Snapshot`]: when the open buckets hold
    /// `k` keys or more whose newest entry is a put, every entry that is
    /// not further from the key than the `k`-th nearest of those, and
    /// otherwise every entry.
    newest: Newest<K>,
    /// The index of the bucket files, as it was at that moment.
    index: Arc<IntervalIndex<K>>,
}

/// For a key, the value of its newest entry so far, `None` for a delete,
/// and the sequence number of that entry. The map keeps the keys sorted.
type Newest<K> = BTreeMap<K, (Option<Vec<u8>>, u64)>;

/// The lock on a store's folder: the file `lock` of the folder, open, with
/// an exclusive lock of the operating system on it. Dropping it releases
/// the lock.
#[derive(Debug)]
pub(crate) struct FolderLock(File);

impl Drop for FolderLock {
    /// Releases the lock, and does not leave that to the closing of the
    /// file. On Linux and macOS a program that this one starts holds a copy
    /// of every open file for a moment, and a lock that was only released
    /// by closing the file would last until that copy is closed too.
    ///
    /// An error is left out: the file is closed next, which releases the
    /// lock as well.
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl<K: Key> Store<K> {
    /// Opens the store on `folder` with the default options.
    ///
    /// A missing folder is created, and a folder with no store in it gets a
    /// new, empty store. A folder with a store gives that store back, with
    /// everything a put or a delete had confirmed, whether the store was
    /// closed or not:
    ///
    /// 1. The list of the store's state, which the last save point wrote,
    ///    is loaded: its bucket files go into the index with the key ranges
    ///    in the list, and the open buckets own the ranges in the list. Of
    ///    a bucket file only the start is read for this, for its key type,
    ///    which must be `K`. A list written before the store had
    ///    several open buckets gives one open bucket that owns every key. A
    ///    folder with a log and no list is a store that stopped before its
    ///    first save point: it starts as a new store does.
    /// 2. The log is read.
    /// 3. The bucket files that the list does not name are removed: the
    ///    store wrote them after its last save point, and their entries are
    ///    all in the log. Only the names the store gives a bucket file are
    ///    removed. The temporary files a write that did not finish left are
    ///    removed too: the file `store-list.tmp`, and every file named as a
    ///    bucket file with `.tmp` at the end, `bucket-000001.tmp` for
    ///    example. No other file is removed or changed.
    /// 4. Every complete record of the log whose sequence number is not
    ///    below the next sequence number in the list is applied, in order,
    ///    exactly as [`Store::put`] and [`Store::delete`] would, without
    ///    adding it to the log again. A full bucket is written to disk as
    ///    it was before. [`Counts::log_records_applied`] is their number.
    ///
    /// Before all of this, the lock on the folder is taken: an exclusive
    /// lock of the operating system on the file `lock` in the folder, which
    /// is created when it is missing. When a store is open on the folder,
    /// in this program or in another, `open` fails at once with
    /// [`Error::InUse`]: it does not wait, and nothing in the folder was
    /// read or changed. The store holds the lock until it is closed or
    /// dropped, or its program ends. The file `lock` holds no data and is
    /// never removed.
    ///
    /// The log is kept, and new records follow it. A damaged or half-written
    /// end, which a crash in the middle of a write leaves, is cut off first:
    /// that write was never confirmed. Bucket ids and sequence numbers go on
    /// where the store stopped.
    ///
    /// A folder with a list and no log is a store that was closed before the
    /// store had a log. It opens as a closed store, and gets a log.
    ///
    /// With [`Options::sync_writes`] there are two more steps, so that a
    /// write this store confirms cannot be lost with the log it is in. The
    /// folder is forced to disk, and when `open` created it, the folder
    /// above it too: that makes the name of the log file last. And when the
    /// log held a record, the store makes a save point after it applied the
    /// log: the records of an earlier store may never have reached the
    /// disk, and a new record behind them would be lost with them. Neither
    /// is counted in [`Counts::log_forced_to_disk`].
    ///
    /// These are errors, and nothing in the folder is changed: the folder
    /// holds a store of another key type than `K`
    /// ([`Error::WrongKeyType`]): its list and its log both name that key
    /// type, or the one of the two that is there does, which is the log for
    /// a store that stopped before its first save point; the folder
    /// holds bucket files but neither a list nor a log, which is a store of
    /// the format before the log that was not closed
    /// ([`Error::MissingList`]); the list is damaged, cut short or of an
    /// unknown version, or names another key type than the log does
    /// ([`Error::StoreList`]); the list names a bucket file
    /// that is missing ([`Error::MissingBucketFile`]), or one with a key
    /// type other than `K`, of which only the start is read
    /// ([`Error::UnusableBucketFile`]); the log has a wrong marker or an
    /// unknown version, or names another key type than the list does
    /// ([`Error::Log`]). A list or a log from before the files named their
    /// key type is one of `u64` keys. Files are removed only
    /// after the list and the log have been read without an error. The file
    /// `lock` may have been created; the lock on it is released again.
    pub fn open(folder: impl AsRef<Path>) -> Result<Store<K>, Error> {
        Store::open_with(folder, Options::default())
    }

    /// Opens the store on `folder` as [`Store::open`] does, with these
    /// options. A bucket capacity of 0 is an error, and so are a limit of 0
    /// open buckets and a log size of 0 bytes.
    ///
    /// The owned ranges of a store are kept as they are, also when there
    /// are more of them than `max_open_buckets` now allows. Then no range
    /// is split any further.
    pub fn open_with(folder: impl AsRef<Path>, options: Options) -> Result<Store<K>, Error> {
        if options.bucket_capacity == 0 {
            return Err(Error::ZeroBucketCapacity);
        }
        if options.max_open_buckets == 0 {
            return Err(Error::ZeroMaxOpenBuckets);
        }
        if options.max_log_bytes == 0 {
            return Err(Error::ZeroMaxLogBytes);
        }
        let folder = folder.as_ref();
        // The folders that are created here: `folder` and those above it.
        let created: Vec<&Path> = folder
            .ancestors()
            .take_while(|path| !path.as_os_str().is_empty() && !path.exists())
            .collect();
        fs::create_dir_all(folder)?;
        // Before anything in the folder is read, removed or written.
        let lock = lock_folder(folder)?;
        let list = read_store_list::<K>(folder);
        let log_path = folder.join(LOG_FILE_NAME);
        // The records of the log, or `None` when the folder has no log.
        let logged = match read_log::<K>(&log_path) {
            Ok(contents) => Ok(Some(contents.records)),
            Err(LogError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        };
        // The store holds keys of the type `K`: a store of another key type
        // is refused, before anything else is said of its files.
        if let Some(store) = other_key_type(&list, &logged) {
            return Err(Error::WrongKeyType {
                store,
                opened: K::TYPE,
            });
        }
        let list = list?;
        let logged = logged?;
        let list = match list {
            Some(list) => list,
            None => {
                if logged.is_none() {
                    for entry in fs::read_dir(folder)? {
                        let name = entry?.file_name();
                        let name = name.to_string_lossy();
                        if name.starts_with(BUCKET_FILE_PREFIX) && !is_temporary_name(&name) {
                            return Err(Error::MissingList);
                        }
                    }
                }
                StoreList {
                    buckets: Vec::new(),
                    open_starts: Vec::new(),
                    next_bucket_id: 1,
                    next_sequence: 1,
                }
            }
        };
        let mut index = IntervalIndex::new();
        for (id, interval) in &list.buckets {
            let id = *id;
            let name = bucket_file_name(id);
            if !folder.join(&name).is_file() {
                return Err(Error::MissingBucketFile(name));
            }
            // The store holds keys of the type `K`. Only the start of the
            // file is read for this: the rest is read when a key is looked
            // for in it, and any other damage is found then.
            let unusable = match read_bucket_file_key_type(folder.join(&name)) {
                Ok(file) if file == K::TYPE => None,
                Ok(file) => Some(BucketFileError::WrongKeyType {
                    file,
                    expected: K::TYPE,
                }),
                Err(error @ BucketFileError::UnknownKeyType(_)) => Some(error),
                Err(_) => None,
            };
            if let Some(error) = unusable {
                return Err(Error::UnusableBucketFile { name, error });
            }
            index.insert(interval.clone(), id);
        }
        // The list and the log have been read: from here the folder changes.
        remove_leftover_files(folder, &list.buckets)?;
        let log = LogWriter::open(&log_path)?;
        if options.sync_writes {
            // The name of the log file must be on disk before a write in it
            // is confirmed. An earlier open without the option may have
            // created the log, so this is done at every open.
            sync_folder(folder)?;
            for path in created {
                sync_folder(folder_above(path))?;
            }
        }
        let log_held_records = logged.as_ref().is_some_and(|records| !records.is_empty());
        let first_sequence = list.next_sequence;
        let writer = Writer {
            log,
            buckets_at_save_point: list.buckets.len(),
            log_not_forced: false,
            #[cfg(test)]
            fail_next_log_write: false,
            #[cfg(test)]
            fail_next_log_sync: false,
            #[cfg(test)]
            fail_log_writes_with_key: None,
            #[cfg(test)]
            fail_log_syncs_with_key: None,
            #[cfg(test)]
            hold_next_log_write: None,
        };
        let state = State {
            open: OpenBuckets::from_starts(
                list.open_starts,
                options.max_open_buckets,
                options.bucket_capacity,
            )
            .expect("the starts of a list are in ascending order"),
            next_bucket_id: list.next_bucket_id,
            index: Arc::new(index),
            buckets: list.buckets,
            last_sequence: first_sequence - 1,
            log_records_applied: 0,
        };
        let store = Store {
            folder: folder.to_path_buf(),
            max_log_bytes: options.max_log_bytes,
            sync_writes: options.sync_writes,
            line: Mutex::new(Line {
                waiting: Vec::new(),
                done: BTreeMap::new(),
                next_ticket: 0,
                writing: false,
                panicked: false,
            }),
            line_moved: Condvar::new(),
            writer: Mutex::new(writer),
            state: RwLock::new(state),
            log_written_to: AtomicU64::new(0),
            log_forced_to_disk: AtomicU64::new(0),
            files_read_by_get: AtomicU64::new(0),
            files_read_by_scan: AtomicU64::new(0),
            files_read_by_nearest: AtomicU64::new(0),
            _lock: lock,
        };
        for record in logged.unwrap_or_default() {
            let (key, sequence, value) = parts(&record);
            // A record below the list's next sequence number is in a bucket
            // file the list names: the store stopped between writing the
            // list and starting the log again.
            if sequence >= first_sequence {
                store.apply(key.clone(), sequence, value)?;
                store.state_mut().log_records_applied += 1;
            }
        }
        if store.sync_writes && log_held_records {
            // The records of the earlier store may not be on disk, and
            // forcing the log now does not say that they are. After the
            // save point nothing depends on them.
            store.save_point(&mut store.writer())?;
        }
        Ok(store)
    }

    /// Opens the store on `folder` only if a store is there, with the
    /// default options. It never makes a store: on a folder that is missing
    /// or holds no store it fails with [`Error::NoStore`], and has created
    /// and changed nothing, the file `lock` included.
    ///
    /// A folder holds a store when it has a list of a store's state, a log
    /// or a file with the name of a bucket file. Such a folder is opened as
    /// [`Store::open`] opens it, with the same errors.
    pub fn open_existing(folder: impl AsRef<Path>) -> Result<Store<K>, Error> {
        Store::open_existing_with(folder, Options::default())
    }

    /// Opens the store on `folder` as [`Store::open_existing`] does, with
    /// these options.
    pub fn open_existing_with(
        folder: impl AsRef<Path>,
        options: Options,
    ) -> Result<Store<K>, Error> {
        if !holds_store(folder.as_ref())? {
            return Err(Error::NoStore);
        }
        Store::open_with(folder, options)
    }

    /// Stores `value` under `key`. A key can be put again with a new value:
    /// from then on [`Store::get`] returns only the newest one.
    ///
    /// The entry gets the next sequence number. Its record is first added
    /// to the log, with one write to the file, and only then the entry goes
    /// into the open bucket that owns the key. When the log cannot be
    /// written, the error is returned and the store is unchanged. With
    /// [`Options::sync_writes`] the log is then forced to disk, and the put
    /// returns only after that. When that forcing fails, the put returns
    /// the error, and every later put and delete returns
    /// [`Error::LogNotForced`] and changes nothing. When the
    /// entry fills the bucket, the bucket is written to disk, and its range
    /// is split in two while the store has fewer open buckets than
    /// [`Options::max_open_buckets`]. When the log has grown past
    /// [`Options::max_log_bytes`], the store then makes a save point.
    ///
    /// Any number of threads may call this at once. The puts and deletes
    /// that wait while another one is added to the log share one write to
    /// the log file and one forcing: see the section on threads at
    /// [`Store`]. A put still returns only when its own record is in the
    /// log, forced to disk with the option, and in the store. The save
    /// point is then made once for the group, and its error, when it
    /// fails, goes to the last write of the group.
    ///
    /// An old value is not removed. It stays where it is, in an open bucket
    /// or in its bucket file on disk, until buckets are merged in a later
    /// milestone. It is never returned.
    pub fn put(&self, key: K, value: &[u8]) -> Result<(), Error> {
        self.add(key, Some(value))
    }

    /// Deletes `key`: from then on [`Store::get`] returns `None` for it and
    /// [`Store::scan`] leaves it out, until the key is put again. Deleting a
    /// key that was never put, or that is deleted already, is not an error.
    ///
    /// A delete is written like a put, as an entry that says "this key is
    /// gone". The entry gets the next sequence number, its record is added
    /// to the log first, the log is forced to disk with
    /// [`Options::sync_writes`], and it goes into the open bucket that owns
    /// the key. It can fill that bucket, which is then written to disk as after a
    /// put. No bucket file is changed.
    ///
    /// So a delete does not give space back. The delete entry takes a place
    /// itself, and the values of the key stay where they are, in an open
    /// bucket or in their bucket files on disk. The space of a deleted key
    /// is not given back until buckets are merged in a later milestone.
    pub fn delete(&self, key: K) -> Result<(), Error> {
        self.add(key, None)
    }

    /// Adds an entry for `key`: a put with `Some` value, or a delete with
    /// `None`. The write gets into the line and returns when it is done:
    /// its record is in the log, forced to disk with
    /// [`Options::sync_writes`], and its entry is in the store, or it has
    /// failed.
    ///
    /// While another thread writes a group, this one waits, and that thread
    /// or a later one may do this write with its group. Otherwise this
    /// thread takes every write that waits in the line, its own among them,
    /// writes them as [`Store::write_group`] does it, and hands the other
    /// threads their results.
    fn add(&self, key: K, value: Option<&[u8]>) -> Result<(), Error> {
        // The sequence number is given when the record is written.
        let record = match value {
            Some(value) => LogRecord::Put {
                key,
                sequence: 0,
                value: value.to_vec(),
            },
            None => LogRecord::Delete { key, sequence: 0 },
        };
        let mut line = self.line();
        let ticket = line.next_ticket;
        line.next_ticket += 1;
        line.waiting.push((ticket, record));
        while line.writing {
            line = self.line_moved.wait(line).expect(LOCK_POISONED);
            assert!(!line.panicked, "{LOCK_POISONED}");
            if let Some(result) = line.done.remove(&ticket) {
                return result;
            }
        }
        // No thread writes, so no thread has taken this write: it is in the
        // group this thread takes now.
        line.writing = true;
        let (tickets, mut records): (Vec<u64>, Vec<LogRecord<K>>) =
            mem::take(&mut line.waiting).into_iter().unzip();
        drop(line);

        let writing = WritingGroup(self);
        let results = self.write_group(&mut records);
        // The group is written, so nothing is to tell the line.
        mem::forget(writing);

        let mut line = self.line();
        line.writing = false;
        let mut own = Ok(());
        for (other, result) in tickets.into_iter().zip(results) {
            if other == ticket {
                own = result;
            } else {
                line.done.insert(other, result);
            }
        }
        drop(line);
        self.line_moved.notify_all();
        own
    }

    /// Writes a group of puts and deletes, in the order of `records`, and
    /// returns the result of each: the records get the next sequence
    /// numbers and go into the log with one write to the file, the log is
    /// forced to disk once with [`Options::sync_writes`], and the entries
    /// go into the store one after the other.
    ///
    /// The group is written in more than one part in two cases. A part
    /// never holds more records for one open bucket than the bucket has
    /// room for: a full bucket is written to disk before the log takes
    /// another record for it, so that an error there leaves the store
    /// unchanged. And when the write of a part to the log fails, each of
    /// its records is added again alone, so that a write only fails when
    /// its own record cannot be written.
    ///
    /// It holds the writer lock from start to end, so one group is written
    /// at a time.
    fn write_group(&self, records: &mut [LogRecord<K>]) -> Vec<Result<(), Error>> {
        let mut writer = self.writer();
        let mut results = Vec::with_capacity(records.len());
        // The records before this one go into the log alone.
        let mut alone_before = 0;
        while results.len() < records.len() {
            let rest = &mut records[results.len()..];
            if writer.log_not_forced {
                results.push(Err(Error::LogNotForced));
                continue;
            }
            // Only after an earlier write of the full bucket failed. It is
            // done before the record is logged, so that an error here
            // leaves the store unchanged.
            if let Err(error) = self.flush_if_full(parts(&rest[0]).0) {
                results.push(Err(error));
                continue;
            }
            let alone = results.len() < alone_before;
            let part = if alone { 1 } else { self.fitting(rest) };
            let part = &mut rest[..part];
            match self.log(&mut writer, part) {
                Ok(()) => results.extend(self.apply_logged(&mut writer, part)),
                Err(error) if part.len() == 1 => results.push(Err(error)),
                Err(_) => alone_before = results.len() + part.len(),
            }
        }
        results
    }

    /// Writes the open bucket that owns `key` to disk when it is full.
    fn flush_if_full(&self, key: &K) -> Result<(), Error> {
        let (at, is_full) = {
            let state = self.state();
            let at = state.open.owner(key);
            (at, state.open.bucket(at).is_full())
        };
        if is_full {
            self.flush_full(at)?;
        }
        Ok(())
    }

    /// How many of the first of `records` can be logged together: all of
    /// them, or the ones before the first that finds no room in its open
    /// bucket when the ones before it are in.
    fn fitting(&self, records: &[LogRecord<K>]) -> usize {
        let state = self.state();
        let mut room = BTreeMap::new();
        for (before, record) in records.iter().enumerate() {
            let at = state.open.owner(parts(record).0);
            let room = room
                .entry(at)
                .or_insert_with(|| state.open.capacity() - state.open.bucket(at).len());
            if *room == 0 {
                return before;
            }
            *room -= 1;
        }
        records.len()
    }

    /// Gives `records` the next sequence numbers and adds them to the log
    /// with one write to the file. When that fails, nothing is in the log
    /// and the store is unchanged.
    fn log(&self, writer: &mut Writer<K>, records: &mut [LogRecord<K>]) -> Result<(), Error> {
        let next = self.state().last_sequence + 1;
        for (record, number) in records.iter_mut().zip(next..) {
            match record {
                LogRecord::Put { sequence, .. } | LogRecord::Delete { sequence, .. } => {
                    *sequence = number;
                }
            }
        }
        append_to_log(writer, records)?;
        self.log_written_to.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if holds_key(records, writer.fail_log_syncs_with_key.as_ref()) {
            writer.fail_next_log_sync = true;
        }
        Ok(())
    }

    /// Finishes the writes whose `records` were just added to the log, and
    /// returns the result of each: forces the log to disk once with
    /// [`Options::sync_writes`], puts the entries into the store in order,
    /// and makes a save point when the log has grown past its limit.
    fn apply_logged(
        &self,
        writer: &mut Writer<K>,
        records: &[LogRecord<K>],
    ) -> Vec<Result<(), Error>> {
        // The records are in the log, so the entries go into the store
        // too, whether the log could be forced to disk or not: the store in
        // memory and the log must say the same.
        let forced = self.force_log_for_write(writer);
        writer.log_not_forced = forced.is_err();
        let mut results: Vec<Result<(), Error>> = records
            .iter()
            .map(|record| {
                let (key, sequence, value) = parts(record);
                self.apply(key.clone(), sequence, value)?;
                match &forced {
                    Ok(()) => Ok(()),
                    // Every write of the group gets the error: none of
                    // them was forced to disk.
                    Err(error) => Err(io::Error::new(error.kind(), error.to_string()).into()),
                }
            })
            .collect();
        if let Some(last @ Ok(())) = results.last_mut() {
            if writer.log.file_len() > self.max_log_bytes {
                *last = self.save_point(writer);
            }
        }
        results
    }

    /// Forces the log to disk once for the puts and deletes that were just
    /// added to it, and counts it, when the store was opened with
    /// [`Options::sync_writes`]. Does nothing without it.
    fn force_log_for_write(&self, writer: &mut Writer<K>) -> io::Result<()> {
        if !self.sync_writes {
            return Ok(());
        }
        #[cfg(test)]
        if mem::take(&mut writer.fail_next_log_sync) {
            return Err(io::Error::other(
                "the test made the forcing of the log fail",
            ));
        }
        writer.log.sync()?;
        self.log_forced_to_disk.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Puts an entry for `key` with this sequence number into the open
    /// bucket that owns the key: a put with `Some` value, or a delete with
    /// `None`. Writes the bucket to disk when that fills it. Nothing is
    /// added to the log: the record is there already, from [`Store::log`]
    /// or from before the store was opened.
    ///
    /// Only for the thread that holds the writer lock, or for `open`,
    /// which has the store to itself. The same holds for
    /// [`Store::flush_full`] and [`Store::write`].
    fn apply(&self, key: K, sequence: u64, value: Option<&[u8]>) -> Result<(), Error> {
        let (at, is_full) = {
            // One change under the lock: a reader sees the store before
            // this write or after it.
            let mut state = self.state_mut();
            // The full bucket stays in its place until its file is
            // complete: see `Store::write`.
            let at = match value {
                Some(value) => state.open.add_put(key, sequence, value),
                None => state.open.add_delete(key, sequence),
            }
            .expect("the open bucket has room");
            state.last_sequence = sequence;
            (at, state.open.bucket(at).is_full())
        };
        if is_full {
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
    ///
    /// The answer is what the store held at one moment between the start
    /// of the call and its return. The lock of the store is held only while
    /// the entry of the open bucket and the names of the bucket files are
    /// copied, and not while the files are read.
    pub fn get(&self, key: &K) -> Result<Option<Vec<u8>>, Error> {
        let point = Interval::new(key.clone(), key.clone()).expect("a key is not above itself");
        let snapshot = self.snapshot(&point);
        let mut newest = self.read_files(snapshot, &point, &self.files_read_by_get)?;
        Ok(newest.remove(key).and_then(|(value, _)| value))
    }

    /// Returns the entries whose keys are in `range`, as pairs of key and
    /// value, sorted by key, ascending. A key that was put several times is
    /// there once, with its newest value. A key whose newest entry is a
    /// delete is left out. When no key is in the range the list is empty.
    ///
    /// It reads the open buckets whose ranges reach into the range and the
    /// bucket files the index names for the range, and no other file.
    ///
    /// The list is what the store held at one moment between the start of
    /// the call and its return: every write before that moment is in it,
    /// and no write after it. The lock of the store is held only while the
    /// entries of the open buckets and the names of the bucket files are
    /// copied, and not while the files are read.
    pub fn scan(&self, range: Interval<K>) -> Result<Vec<(K, Vec<u8>)>, Error> {
        let snapshot = self.snapshot(&range);
        let newest = self.read_files(snapshot, &range, &self.files_read_by_scan)?;
        Ok(newest
            .into_iter()
            .filter_map(|(key, (value, _))| Some((key, value?)))
            .collect())
    }

    /// Copies from memory, under the lock of the state, what a read of
    /// `range` needs: the entries of the range in the open buckets, and the
    /// bucket files the index names for the range. The lock is free again
    /// when this returns.
    ///
    /// The copy and those files together are the store at this moment. The
    /// files are complete on disk and never change, so they can be read
    /// later, whatever is written in between.
    fn snapshot(&self, range: &Interval<K>) -> Snapshot<K> {
        let state = self.state();
        let mut newest = Newest::new();
        // The open buckets whose ranges reach into the range: from the
        // owner of its low end to the owner of its high end.
        for at in state.open.owner(range.low())..=state.open.owner(range.high()) {
            collect_newest(&mut newest, state.open.bucket(at), range);
        }
        Snapshot {
            newest,
            files: state.index.search(range),
        }
    }

    /// Reads the bucket files of a snapshot, without any lock, and adds
    /// their entries in `range` to the ones the snapshot copied. Every file
    /// read is counted in `files_read`.
    fn read_files(
        &self,
        snapshot: Snapshot<K>,
        range: &Interval<K>,
        files_read: &AtomicU64,
    ) -> Result<Newest<K>, Error> {
        let mut newest = snapshot.newest;
        for id in snapshot.files {
            files_read.fetch_add(1, Ordering::Relaxed);
            let bucket = read_bucket_file(self.bucket_path(id))?;
            collect_newest(&mut newest, &bucket, range);
        }
        Ok(newest)
    }

    /// Closes the store with a save point.
    ///
    /// Every open bucket that holds entries is written as a bucket file, in
    /// ascending order of the owned ranges. No range is split for this.
    /// Then the list of the store's state is written into the folder, with
    /// the owned ranges, in place of the list of the save point before, and
    /// the log is started again, empty. When `close` has returned without
    /// an error, [`Store::open`] on the folder gives the data back without
    /// a record of the log, and routes keys as this store did.
    ///
    /// A store that is dropped without `close` makes no save point. That is
    /// the same as a crash: `open` gives the data back from the log.
    ///
    /// # What is forced to disk
    ///
    /// Before `close` returns it forces to disk, in this order:
    ///
    /// 1. every bucket file written since the last save point, the ones
    ///    written when a bucket was full and the ones `close` wrote itself;
    /// 2. the list of the store's state, before it gets its real name;
    /// 3. the folder itself, which is what makes the new names of the files
    ///    last.
    ///
    /// The third step is left out on Windows: a folder cannot be forced to
    /// disk there. On Linux and macOS it is done.
    ///
    /// When forcing fails, `close` returns the error, and the data is as
    /// safe as it was before: it is in the log.
    ///
    /// `close` releases the lock on the folder, also when it returns an
    /// error: the store is gone then, and the folder can be opened again.
    /// The file `lock` stays in the folder.
    pub fn close(self) -> Result<(), Error> {
        // The store is dropped when this returns, and the lock with it.
        self.save_point(&mut self.writer())
    }

    /// Makes the folder complete without the log: writes every open bucket
    /// that holds entries as a bucket file, forces the bucket files written
    /// since the last save point to disk, writes the list of the store's
    /// state and forces it and the folder to disk, and then starts the log
    /// again, empty.
    ///
    /// The log is cut last. A store that stops before that has the new list
    /// and the old log, whose records are all below the list's next
    /// sequence number, and `open` leaves them out.
    ///
    /// The caller holds the writer lock: `writer` is what it guards. So no
    /// put and no delete is applied while the save point is made. Reads go
    /// on: the lock of the state is held only for the moments in which an
    /// open bucket is replaced by its file.
    fn save_point(&self, writer: &mut Writer<K>) -> Result<(), Error> {
        let open_buckets = self.state().open.count();
        for at in 0..open_buckets {
            self.write(at, false)?;
        }
        for path in self.written_since_save_point(writer) {
            // Opened for writing: Windows forces a file to disk only then.
            OpenOptions::new().write(true).open(path)?.sync_all()?;
        }
        let list = {
            let state = self.state();
            StoreList {
                open_starts: state.open.starts().to_vec(),
                next_bucket_id: state.next_bucket_id,
                next_sequence: state.last_sequence + 1,
                buckets: state.buckets.clone(),
            }
        };
        write_store_list(&self.folder, &list)?;
        sync_folder(&self.folder)?;
        writer.buckets_at_save_point = list.buckets.len();
        writer.log.clear()?;
        // Everything is in bucket files that were forced to disk, and the
        // log is empty: a forcing that failed before has lost nothing.
        writer.log_not_forced = false;
        Ok(())
    }

    /// The paths of the bucket files written since the last save point, or
    /// since the store was opened.
    fn written_since_save_point(&self, writer: &Writer<K>) -> Vec<PathBuf> {
        self.state().buckets[writer.buckets_at_save_point..]
            .iter()
            .map(|(id, _)| self.bucket_path(*id))
            .collect()
    }

    /// Returns the counts of this store since it was opened: the bucket
    /// files read by [`Store::get`] and by [`Store::scan`], the bucket files
    /// on disk, the records of the log that [`Store::open`] applied, and the
    /// times the log was written to and forced to disk for a write.
    ///
    /// It does not wait for a write. While other threads read and write,
    /// each count is right for a moment during the call, but the counts are
    /// not all taken at the same moment.
    pub fn counts(&self) -> Counts {
        let (bucket_files, log_records_applied) = {
            let state = self.state();
            (state.buckets.len() as u64, state.log_records_applied)
        };
        Counts {
            files_read_by_get: self.files_read_by_get.load(Ordering::Relaxed),
            files_read_by_scan: self.files_read_by_scan.load(Ordering::Relaxed),
            files_read_by_nearest: self.files_read_by_nearest.load(Ordering::Relaxed),
            bucket_files,
            log_records_applied,
            log_written_to: self.log_written_to.load(Ordering::Relaxed),
            log_forced_to_disk: self.log_forced_to_disk.load(Ordering::Relaxed),
        }
    }

    /// Returns what the store holds now: its bucket files, the bytes of the
    /// files in its folder, its open buckets, the entries that wait in
    /// memory, the size of its log and the next sequence number. Reading
    /// the sizes of the files in the folder can fail.
    ///
    /// It waits for a put, a delete or a save point of another thread to
    /// end, and no write is applied while it runs, so the numbers belong
    /// together.
    pub fn stats(&self) -> Result<Stats, Error> {
        let writer = self.writer();
        let mut bytes_on_disk = 0;
        for entry in fs::read_dir(&self.folder)? {
            // The size is asked of the file itself. On Windows the size a
            // folder's listing gives for a file that is open and was written
            // to, as the log is, can be an old one.
            let metadata = fs::metadata(entry?.path())?;
            if metadata.is_file() {
                bytes_on_disk += metadata.len();
            }
        }
        let state = self.state();
        let entries_in_memory: usize = state.open.buckets().iter().map(Bucket::len).sum();
        Ok(Stats {
            bucket_files: state.buckets.len() as u64,
            bytes_on_disk,
            open_buckets: state.open.count() as u64,
            entries_in_memory: entries_in_memory as u64,
            log_bytes: writer.log.file_len(),
            next_sequence: state.last_sequence + 1,
        })
    }

    /// Takes the lock of the line.
    fn line(&self) -> MutexGuard<'_, Line<K>> {
        let line = self.line.lock().expect(LOCK_POISONED);
        assert!(!line.panicked, "{LOCK_POISONED}");
        line
    }

    /// Takes the writer lock. A thread that panicked while it held the
    /// lock may have left a write half applied, so this panics then too.
    fn writer(&self) -> MutexGuard<'_, Writer<K>> {
        self.writer.lock().expect(LOCK_POISONED)
    }

    /// Takes the lock of the state for reading. Any number of threads hold
    /// it at once.
    fn state(&self) -> RwLockReadGuard<'_, State<K>> {
        self.state.read().expect(LOCK_POISONED)
    }

    /// Takes the lock of the state for changing it. Only the thread that
    /// holds the writer lock does this, and `open`.
    fn state_mut(&self) -> RwLockWriteGuard<'_, State<K>> {
        self.state.write().expect(LOCK_POISONED)
    }

    /// Writes the full open bucket at `at` to its file. Then, when the store
    /// has fewer open buckets than the limit and the keys of the bucket were
    /// not all equal, splits the range the bucket owned in two, and two
    /// empty open buckets take the halves. Otherwise the bucket starts empty
    /// again with the same range.
    fn flush_full(&self, at: usize) -> Result<(), Error> {
        self.write(at, true)
    }

    /// Writes the open bucket at `at` to its file, adds the range of the
    /// keys it holds to the index and takes the bucket out of the memory.
    /// With `split`, empty buckets take its place as
    /// `OpenBuckets::take_and_split` says: two, each with one half of the
    /// owned range, or one. Without it, one empty bucket with the same
    /// owned range. Nothing is done when the bucket holds no entry.
    ///
    /// The file is written while the bucket is still open, and readers are
    /// not held up by that: the lock of the state is only shared then. When
    /// the file is complete, the bucket leaves the memory and its file
    /// enters the index in one step under the lock, so a reader finds every
    /// entry in exactly one of the two.
    fn write(&self, at: usize, split: bool) -> Result<(), Error> {
        let (id, interval) = {
            // Only the thread with the writer lock changes the state, and
            // that is this thread: the bucket is the same after this block.
            let state = self.state();
            let Some(interval) = state.open.bucket(at).interval() else {
                return Ok(());
            };
            let id = BucketId(state.next_bucket_id);
            // No file is there under this id: `open` removed the bucket
            // files that the list did not name.
            write_bucket_file(self.bucket_path(id), state.open.bucket(at))?;
            (id, interval)
        };
        let mut state = self.state_mut();
        Arc::make_mut(&mut state.index).insert(interval.clone(), id);
        state.buckets.push((id, interval));
        if split {
            state.open.take_and_split(at);
        } else {
            state.open.take(at);
        }
        state.next_bucket_id += 1;
        Ok(())
    }

    /// The path of the file of the bucket `id`.
    fn bucket_path(&self, id: BucketId) -> PathBuf {
        self.folder.join(bucket_file_name(id))
    }
}

impl<K: NumberKey> Store<K> {
    /// Returns the `k` keys of the store nearest to `key`, each with its
    /// value, as pairs of key and value. The nearest key comes first; of
    /// two keys at the same distance, the lower key comes first. So `key`
    /// itself, when it is in the store, is the first. A key that was put
    /// several times is there once, with its newest value, and a key whose
    /// newest entry is a delete is never in the answer. A store with fewer
    /// than `k` keys gives all of them, and a `k` of 0 gives an empty
    /// list.
    ///
    /// The distance of two keys is [`NumberKey::distance`]: for `u64` and
    /// `i64` the exact difference, and for [`FloatKey`](pli_engine::FloatKey)
    /// the difference as an `f64` gives it. An infinity is infinitely far
    /// from every other key, so a search for an infinity that is not in
    /// the store gives the lowest keys of the store.
    ///
    /// # Only for keys that are numbers
    ///
    /// `nearest` is there for a store whose key type is a [`NumberKey`]:
    /// `u64`, `i64` and [`FloatKey`](pli_engine::FloatKey). A store of
    /// `String` keys has no `nearest`, and a call does not compile,
    /// because two texts have no natural distance: there is no one number
    /// that says how far `"apple"` is from `"apricot"`. For text, ask for
    /// a range of keys with [`Store::scan`].
    ///
    /// This compiles:
    ///
    /// ```no_run
    /// use pli_local::Store;
    ///
    /// let store = Store::<u64>::open("folder")?;
    /// let three_nearest = store.nearest(&40, 3)?;
    /// # Ok::<(), pli_local::Error>(())
    /// ```
    ///
    /// And this does not:
    ///
    /// ```compile_fail,E0599
    /// use pli_local::Store;
    ///
    /// let store = Store::<String>::open("folder")?;
    /// let three_nearest = store.nearest(&String::from("forty"), 3)?;
    /// # Ok::<(), pli_local::Error>(())
    /// ```
    ///
    /// # What it reads
    ///
    /// It looks into the open buckets around the key, and then reads the
    /// bucket files in the order [`IntervalIndex::nearest_first`] gives
    /// them: the file whose key range is nearest to the key first. It
    /// stops as soon as it has `k` keys and the next file is further from
    /// the key than the last of them, so a search for a few keys reads a
    /// few files: when the answer has `k` keys, no file was read whose
    /// range is further from the key than the last key of the answer.
    /// [`Counts::files_read_by_nearest`] counts the files.
    ///
    /// Stopping there is right. Every bucket file that holds an entry of a
    /// key has a range that is not further from the searched key than that
    /// key is. So once every file up to the distance of the `k`-th key is
    /// read, the newest entry of every key that near is known, a delete
    /// too, and no key that was not seen is nearer.
    ///
    /// The answer is what the store held at one moment between the start
    /// of the call and its return, as the answer of a scan is. The lock of
    /// the store is held only while the entries of the open buckets are
    /// copied and the index of the bucket files is taken as it is at that
    /// moment, and not while the files are read. An error reading a bucket
    /// file is returned as [`Store::scan`] returns it.
    pub fn nearest(&self, key: &K, k: usize) -> Result<Vec<(K, Vec<u8>)>, Error> {
        if k == 0 {
            return Ok(Vec::new());
        }
        let snapshot = self.nearest_snapshot(key, k);
        self.read_nearest(snapshot, key, k)
    }

    /// Copies from memory, under the lock of the state, what a search for
    /// the `k` keys nearest to `key` needs: the entries of the open
    /// buckets that can matter, and the index of the bucket files. The
    /// lock is free again when this returns.
    ///
    /// It does not copy every open bucket. It starts at the open bucket
    /// that owns the key and goes outwards, to the nearer of the next
    /// bucket below and the next above. An entry in an open bucket is
    /// newer than every entry of the same key in a bucket file, so a key
    /// whose newest entry in the open buckets is a put is in the store.
    /// Once `k` such keys are found, the answer reaches no further than
    /// the `k`-th nearest of them, and an open bucket whose whole range is
    /// further away is not looked into.
    fn nearest_snapshot(&self, key: &K, k: usize) -> NearestSnapshot<K> {
        let state = self.state();
        let starts = state.open.starts();
        // The newest entry of every key in the buckets looked into. All
        // the entries of a key are in the one bucket that owns it.
        let mut entries: Vec<&Entry<K>> = Vec::new();
        // The distances of the keys among them whose newest entry is a
        // put, the `k` lowest only, with the highest of those on top.
        let mut nearest_puts: BinaryHeap<K::Distance> = BinaryHeap::new();
        // The buckets from `lowest` to `highest` are looked into.
        let owner = state.open.owner(key);
        let (mut lowest, mut highest) = (owner, owner);
        let mut at = owner;
        let limit = loop {
            let mut newest: BTreeMap<&K, &Entry<K>> = BTreeMap::new();
            for entry in state.open.bucket(at).entries() {
                let held = newest.entry(entry.key()).or_insert(entry);
                if entry.sequence() > held.sequence() {
                    *held = entry;
                }
            }
            for entry in newest.into_values() {
                entries.push(entry);
                if entry.is_delete() {
                    continue;
                }
                let distance = key.distance(entry.key());
                if nearest_puts.len() < k {
                    nearest_puts.push(distance);
                } else if nearest_puts
                    .peek()
                    .is_some_and(|furthest| &distance < furthest)
                {
                    nearest_puts.pop();
                    nearest_puts.push(distance);
                }
            }
            // The distance beyond which no entry of an open bucket
            // matters, once there are `k` puts.
            let limit = (nearest_puts.len() >= k)
                .then(|| nearest_puts.peek().cloned())
                .flatten();
            let within =
                |distance: &K::Distance| limit.as_ref().is_none_or(|limit| distance <= limit);
            // No key of the next bucket below is nearer than the start of
            // the bucket above it, and no key of the next bucket above is
            // nearer than its own start.
            let below = (lowest > 0)
                .then(|| key.distance(&starts[lowest - 1]))
                .filter(within);
            let above = (highest < starts.len())
                .then(|| key.distance(&starts[highest]))
                .filter(within);
            let go_below = match (&below, &above) {
                (None, None) => break limit,
                (Some(below), Some(above)) => below <= above,
                (below, _) => below.is_some(),
            };
            if go_below {
                lowest -= 1;
                at = lowest;
            } else {
                highest += 1;
                at = highest;
            }
        };
        let mut newest = Newest::new();
        for entry in entries {
            if limit
                .as_ref()
                .is_none_or(|limit| &key.distance(entry.key()) <= limit)
            {
                keep_newer(&mut newest, entry);
            }
        }
        NearestSnapshot {
            newest,
            index: Arc::clone(&state.index),
        }
    }

    /// Reads bucket files for a search for the `k` keys nearest to `key`,
    /// without any lock, nearest first, and gives the answer. Every file
    /// read is counted.
    ///
    /// A file is read only while there are fewer than `k` keys with a put
    /// as their newest entry so far, or the file is not further from the
    /// key than the `k`-th nearest of them. A file holds no key nearer
    /// than its own distance, so reading it never brings that `k`-th
    /// distance below the distance of the file: no file that was read is
    /// further away than the last key of the answer.
    fn read_nearest(
        &self,
        snapshot: NearestSnapshot<K>,
        key: &K,
        k: usize,
    ) -> Result<Vec<(K, Vec<u8>)>, Error> {
        let mut newest = snapshot.newest;
        for (id, distance) in snapshot.index.nearest_first(key) {
            if kth_distance(&newest, key, k).is_some_and(|last| distance > last) {
                break;
            }
            self.files_read_by_nearest.fetch_add(1, Ordering::Relaxed);
            let bucket = read_bucket_file(self.bucket_path(id))?;
            for entry in bucket.entries() {
                keep_newer(&mut newest, entry);
            }
        }
        let mut found: Vec<(K::Distance, K, Vec<u8>)> = newest
            .into_iter()
            .filter_map(|(held, (value, _))| Some((key.distance(&held), held, value?)))
            .collect();
        found.sort_by(|one, other| (&one.0, &one.1).cmp(&(&other.0, &other.1)));
        found.truncate(k);
        Ok(found
            .into_iter()
            .map(|(_, held, value)| (held, value))
            .collect())
    }
}

/// What a panic says when a thread panicked while it held a lock of the
/// store.
const LOCK_POISONED: &str = "a thread panicked while it changed the store";

/// Adds `records` to the log, with one write to the file.
fn append_to_log<K: Key>(writer: &mut Writer<K>, records: &[LogRecord<K>]) -> Result<(), Error> {
    #[cfg(test)]
    {
        if mem::take(&mut writer.fail_next_log_write)
            || holds_key(records, writer.fail_log_writes_with_key.as_ref())
        {
            return Err(io::Error::other("the test made the write to the log fail").into());
        }
        if let Some((there, go_on)) = writer.hold_next_log_write.take() {
            there.send(()).expect("the test waits for the write");
            go_on.recv().expect("the test lets the write go on");
        }
    }
    writer.log.append(records)?;
    Ok(())
}

/// Whether one of `records` is for `key`.
#[cfg(test)]
fn holds_key<K: Key>(records: &[LogRecord<K>], key: Option<&K>) -> bool {
    records.iter().any(|record| Some(parts(record).0) == key)
}

/// The key and the sequence number of a record of the log, and the value
/// of a put or `None` for a delete.
fn parts<K: Key>(record: &LogRecord<K>) -> (&K, u64, Option<&[u8]>) {
    match record {
        LogRecord::Put {
            key,
            sequence,
            value,
        } => (key, *sequence, Some(value.as_slice())),
        LogRecord::Delete { key, sequence } => (key, *sequence, None),
    }
}

/// The key type of the store in a folder, when it is another than `K`, the
/// one the folder is opened with. `list` and `logged` are what reading the
/// list and the log as files of `K` keys gave.
///
/// A store writes its list and its log with its own key type. So the folder
/// holds a store of another key type when each of the two that is there
/// names that type: both, or the list in a folder with no log, or the log
/// in a folder with no list. When only one of two names another type, or
/// they name two, the folder is not a whole store of any key type, and the
/// error of the file says so.
fn other_key_type<K: Key>(
    list: &Result<Option<StoreList<K>>, Error>,
    logged: &Result<Option<Vec<LogRecord<K>>>, LogError>,
) -> Option<KeyType> {
    let of_list = match list {
        Err(Error::StoreList(StoreListError::WrongKeyType { file, .. })) => Some(*file),
        Ok(None) => None,
        _ => return None,
    };
    let of_log = match logged {
        Err(LogError::WrongKeyType { file, .. }) => Some(*file),
        Ok(None) => None,
        _ => return None,
    };
    match (of_list, of_log) {
        (Some(list), Some(log)) => (list == log).then_some(list),
        (of_list, of_log) => of_list.or(of_log),
    }
}

/// The name of the file of the bucket `id`.
pub(crate) fn bucket_file_name(id: BucketId) -> String {
    format!("{BUCKET_FILE_PREFIX}{:06}", id.0)
}

/// The bucket id in `name`, when it is the name [`bucket_file_name`] gives
/// a bucket. A name with too few digits, with a zero more than the padding
/// needs, or with a number too large for an identifier is not one: this
/// store never writes it.
pub(crate) fn bucket_id_of(name: &str) -> Option<BucketId> {
    let id = BucketId(name.strip_prefix(BUCKET_FILE_PREFIX)?.parse().ok()?);
    (name == bucket_file_name(id)).then_some(id)
}

/// Whether `name` is a temporary name this store uses: the temporary name
/// of the store list, or a name [`bucket_file_name`] gives, with the
/// temporary suffix at its end.
fn is_temporary_name(name: &str) -> bool {
    name == store_list::TEMPORARY_FILE_NAME
        || name
            .strip_suffix(BUCKET_FILE_TEMPORARY_SUFFIX)
            .is_some_and(|real| bucket_id_of(real).is_some())
}

/// Removes from `folder` what a store that stopped without a save point
/// left there: the temporary files of a write that did not finish, and the
/// bucket files that are not in `named`, the bucket files of the list, in
/// ascending order of id. Only files with a name this store uses are
/// removed, and a folder with such a name is left alone.
fn remove_leftover_files<K: Key>(
    folder: &Path,
    named: &[(BucketId, Interval<K>)],
) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_unnamed_bucket_file = bucket_id_of(name)
            .is_some_and(|id| named.binary_search_by_key(&id.0, |(id, _)| id.0).is_err());
        if (is_temporary_name(name) || is_unnamed_bucket_file) && entry.file_type()?.is_file() {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Whether `folder` holds a store: a list of a store's state, a log, or a
/// file with the name of a bucket file. A folder that is not there holds
/// none.
pub(crate) fn holds_store(folder: &Path) -> io::Result<bool> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == store_list::FILE_NAME || name == LOG_FILE_NAME || bucket_id_of(name).is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Takes the lock on the store's folder: an exclusive lock of the operating
/// system on the file `lock` in it, which is created when it is missing.
/// The lock is held until what is returned is dropped, and the operating
/// system releases it when the program ends.
///
/// It does not wait: when the lock is held, by this program or by another,
/// the error is [`Error::InUse`] at once. The file holds no data and is
/// never removed. A file that was removed while a store held its lock would
/// let a second store lock a new file of the same name.
fn lock_folder(folder: &Path) -> Result<FolderLock, Error> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(folder.join(LOCK_FILE_NAME))?;
    lock_file(file)
}

/// Takes the lock on the store's folder as [`lock_folder`] does, without
/// creating the file `lock`: nothing in the folder is changed. A folder
/// with no file `lock` gives `None`: no store was ever opened on it with
/// this code, so none is open on it now.
pub(crate) fn lock_folder_unchanged(folder: &Path) -> Result<Option<FolderLock>, Error> {
    match File::open(folder.join(LOCK_FILE_NAME)) {
        Ok(file) => lock_file(file).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Error::Io(error)),
    }
}

/// Takes the exclusive lock on the open lock file, without waiting.
fn lock_file(file: File) -> Result<FolderLock, Error> {
    match file.try_lock() {
        Ok(()) => Ok(FolderLock(file)),
        Err(TryLockError::WouldBlock) => Err(Error::InUse),
        Err(TryLockError::Error(error)) => Err(Error::Io(error)),
    }
}

/// Forces `folder` itself to disk, so that the files created in it and
/// renamed in it keep their names after a power loss. Does nothing on
/// Windows: a folder cannot be forced to disk there.
fn sync_folder(folder: &Path) -> io::Result<()> {
    #[cfg(test)]
    FOLDERS_FORCED.with(|forced| forced.borrow_mut().push(folder.to_path_buf()));
    #[cfg(not(windows))]
    {
        fs::File::open(folder)?.sync_all()
    }
    #[cfg(windows)]
    {
        let _ = folder;
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    /// The folders `sync_folder` was called for on this thread, in order.
    static FOLDERS_FORCED: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The folder that holds `path`. For a relative path of one name that is
/// the current folder.
fn folder_above(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Adds the entries of `bucket` whose keys are in `range` to `newest`, a
/// delete with `None` as its value. An entry replaces the one held for its
/// key only when its sequence number is higher.
fn collect_newest<K: Key>(newest: &mut Newest<K>, bucket: &Bucket<K>, range: &Interval<K>) {
    for entry in bucket.entries() {
        if range.contains(entry.key()) {
            keep_newer(newest, entry);
        }
    }
}

/// Adds `entry` to `newest`, a delete with `None` as its value. It replaces
/// the entry held for its key only when its sequence number is higher.
fn keep_newer<K: Key>(newest: &mut Newest<K>, entry: &Entry<K>) {
    let held = newest.get(entry.key());
    if held.is_none_or(|&(_, sequence)| entry.sequence() > sequence) {
        let value = entry.value().map(<[u8]>::to_vec);
        newest.insert(entry.key().clone(), (value, entry.sequence()));
    }
}

/// The distance to `key` of the `k`-th nearest of the keys in `newest`
/// whose entry is a put, or `None` when fewer than `k` keys have one, or
/// `k` is 0.
fn kth_distance<K: NumberKey>(newest: &Newest<K>, key: &K, k: usize) -> Option<K::Distance> {
    let mut distances: Vec<K::Distance> = newest
        .iter()
        .filter(|(_, (value, _))| value.is_some())
        .map(|(held, _)| key.distance(held))
        .collect();
    let last = k.checked_sub(1)?;
    if last >= distances.len() {
        return None;
    }
    Some(distances.select_nth_unstable(last).1.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store_list;
    use pli_engine::{FloatKey, NumberKey};
    use std::thread;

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
            ..Options::default()
        };
        Store::open_with(folder.path(), options).expect("open the store")
    }

    /// The names of all files in the folder, the log too, sorted.
    fn all_files(folder: &tempfile::TempDir) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// The names of the files in the folder beside the log and the lock
    /// file, sorted. Both are there from the first open on, and have their
    /// own tests.
    fn files(folder: &tempfile::TempDir) -> Vec<String> {
        let mut names = all_files(folder);
        names.retain(|name| name != LOG_FILE_NAME && name != LOCK_FILE_NAME);
        names
    }

    /// The key and the sequence number of every entry of a bucket file.
    fn entries_of(folder: &tempfile::TempDir, name: &str) -> Vec<(u64, u64)> {
        read_bucket_file(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .map(|entry| (*entry.key(), entry.sequence()))
            .collect()
    }

    #[test]
    fn get_returns_the_value_that_was_put() {
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        assert_eq!(store.get(&5).expect("get"), Some(b"five".to_vec()));
        assert_eq!(store.get(&6).expect("get"), Some(b"six".to_vec()));
    }

    #[test]
    fn get_returns_none_for_a_key_that_was_never_put() {
        let folder = folder();
        let store = open(&folder);
        assert_eq!(store.get(&5).expect("get"), None);
        store.put(5, b"five").expect("put");
        assert_eq!(store.get(&4).expect("get"), None);
    }

    #[test]
    fn put_replaces_an_earlier_value_of_the_same_key() {
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"old").expect("put");
        store.put(5, b"new and longer").expect("put");
        assert_eq!(
            store.get(&5).expect("get"),
            Some(b"new and longer".to_vec())
        );
    }

    #[test]
    fn an_empty_value_is_a_value() {
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"").expect("put");
        assert_eq!(store.get(&5).expect("get"), Some(Vec::new()));
    }

    #[test]
    fn the_lowest_and_the_highest_key_are_stored() {
        let folder = folder();
        let store = open(&folder);
        store.put(0, b"lowest").expect("put");
        store.put(u64::MAX, b"highest").expect("put");
        assert_eq!(store.get(&0).expect("get"), Some(b"lowest".to_vec()));
        assert_eq!(
            store.get(&u64::MAX).expect("get"),
            Some(b"highest".to_vec())
        );
    }

    #[test]
    fn open_creates_a_missing_folder() {
        let parent = folder();
        let missing = parent.path().join("a").join("b");
        let store = Store::<u64>::open(&missing).expect("open the store");
        assert!(missing.is_dir());
        store.close().expect("close");
    }

    #[test]
    fn open_fails_when_the_path_is_a_file() {
        let parent = folder();
        let file = parent.path().join("file");
        std::fs::write(&file, b"x").expect("write a file");
        assert!(matches!(Store::<u64>::open(&file), Err(Error::Io(_))));
    }

    #[test]
    fn no_bucket_file_is_written_while_the_bucket_is_not_full_and_the_store_is_open() {
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"five").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
    }

    #[test]
    fn close_writes_the_open_bucket_as_a_bucket_file_and_then_the_list() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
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
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        let expected = StoreList {
            buckets: vec![(BucketId(1), range(10, 40)), (BucketId(2), range(30, 30))],
            open_starts: Vec::new(),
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
        let list = read_store_list::<u64>(empty.path()).expect("read the list");
        let expected = StoreList {
            buckets: Vec::new(),
            open_starts: Vec::new(),
            next_bucket_id: 1,
            next_sequence: 1,
        };
        assert_eq!(list, Some(expected));

        let full = folder();
        let store = open_with_capacity(&full, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.close().expect("close");
        assert_eq!(files(&full), ["bucket-000001", store_list::FILE_NAME]);
    }

    #[test]
    fn a_store_closed_and_opened_again_has_its_data() {
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"five").expect("put");
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.get(&5).expect("get"), Some(b"five".to_vec()));
        assert_eq!(store.get(&4).expect("get"), None);
    }

    /// A closed store with a capacity of 2 and the keys 10, 30 and 20: the
    /// files `bucket-000001`, `bucket-000002` and the list.
    fn closed_store(folder: &tempfile::TempDir) {
        let store = open_with_capacity(folder, 2);
        for key in [10u64, 30, 20] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        store.close().expect("close");
    }

    /// The name and the bytes of every file in the folder, beside the lock
    /// file: it holds no data, and on Windows it cannot be read while a
    /// store holds the lock on it.
    fn contents(folder: &tempfile::TempDir) -> Vec<(String, Vec<u8>)> {
        all_files(folder)
            .into_iter()
            .filter(|name| name != LOCK_FILE_NAME)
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
        let error = Store::<u64>::open(folder.path()).expect_err("the folder is refused");
        assert_eq!(contents(folder), before, "open changed the folder");
        error
    }

    #[test]
    fn open_builds_the_index_from_the_list_and_continues_ids_and_sequence_numbers() {
        let folder = folder();
        closed_store(&folder);

        let store = open_with_capacity(&folder, 2);
        assert!(store.state().open.bucket(0).is_empty());
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 3);
        assert_eq!(store.state().index.len(), 2);
        assert_eq!(store.state().index.search(&range(10, 19)), [BucketId(1)]);
        assert_eq!(
            store.state().index.search(&range(20, 20)),
            [BucketId(1), BucketId(2)]
        );
        assert_eq!(store.state().index.search(&range(31, u64::MAX)), []);

        // The next entries get the next sequence numbers and the next id.
        store.put(10, b"newer").expect("put");
        store.put(50, b"v50").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000003"), [(10, 4), (50, 5)]);
        assert_eq!(store.get(&10).expect("get"), Some(b"newer".to_vec()));
        store.close().expect("close");

        // The second close writes the list of all three files.
        let store = open(&folder);
        assert_eq!(store.state().index.len(), 3);
        assert_eq!(store.state().next_bucket_id, 4);
        assert_eq!(store.state().last_sequence, 5);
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
        assert_eq!(store.state().index.len(), 2);
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 3);
        // The files are read only when a key is looked for in them.
        assert!(matches!(store.get(&10), Err(Error::BucketFile(_))));
        assert_eq!(store.get(&99).expect("get"), None);
    }

    /// Removes the log from the folder: what is left is a folder as the
    /// code before the log wrote it.
    fn remove_log(folder: &tempfile::TempDir) {
        fs::remove_file(folder.path().join(LOG_FILE_NAME)).expect("remove the log");
    }

    #[test]
    fn open_refuses_bucket_files_with_neither_a_list_nor_a_log() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join(store_list::FILE_NAME)).expect("remove the list");
        remove_log(&folder);
        assert!(matches!(refused(&folder), Error::MissingList));
    }

    #[test]
    fn open_refuses_the_bucket_files_of_an_earlier_store_that_was_never_closed() {
        // The code before the log left bucket files and nothing else when a
        // store was dropped.
        let folder = folder();
        let store = open_with_capacity(&folder, 1);
        store.put(7, b"seven").expect("put");
        drop(store);
        remove_log(&folder);
        assert_eq!(all_files(&folder), ["bucket-000001", LOCK_FILE_NAME]);
        assert!(matches!(refused(&folder), Error::MissingList));
        let with_options = Store::<u64>::open_with(folder.path(), Options::default());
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
        bytes[8..12].copy_from_slice(&4u32.to_le_bytes());
        fs::write(&list, &bytes).expect("write the list");
        assert!(matches!(
            refused(&folder),
            Error::StoreList(crate::StoreListError::UnknownVersion(4))
        ));
    }

    /// A sound bucket file of text keys, written in place of the file
    /// `name` of the folder.
    fn write_a_bucket_file_of_text_keys(folder: &tempfile::TempDir, name: &str) {
        let path = folder.path().join(name);
        fs::remove_file(&path).expect("remove the bucket file");
        let mut bucket = Bucket::new(1);
        bucket.insert("ten".to_string(), 1, b"v10").expect("room");
        write_bucket_file(&path, &bucket).expect("write the bucket file");
    }

    #[test]
    fn open_refuses_a_bucket_file_of_another_key_type_and_names_it() {
        let folder = folder();
        closed_store(&folder);
        write_a_bucket_file_of_text_keys(&folder, "bucket-000002");
        let error = refused(&folder);
        assert!(matches!(
            &error,
            Error::UnusableBucketFile {
                name,
                error: pli_engine::BucketFileError::WrongKeyType {
                    file: pli_engine::KeyType::Text,
                    expected: pli_engine::KeyType::U64,
                },
            } if name == "bucket-000002"
        ));
        assert_eq!(
            error.to_string(),
            "the bucket file bucket-000002 cannot be used: the bucket file holds keys of \
             the type text, and keys of the type u64 were expected"
        );
        assert!(matches!(
            Store::<u64>::open_existing(folder.path()),
            Err(Error::UnusableBucketFile { .. })
        ));
    }

    #[test]
    fn open_refuses_a_bucket_file_of_an_unknown_key_type_and_names_it() {
        let folder = folder();
        closed_store(&folder);
        // The byte after the format version is the key type.
        let path = folder.path().join("bucket-000001");
        let mut bytes = fs::read(&path).expect("read the bucket file");
        assert_eq!(bytes[8..13], [3, 0, 0, 0, 1]);
        bytes[12] = 9;
        fs::write(&path, bytes).expect("overwrite");
        let error = refused(&folder);
        assert!(matches!(
            &error,
            Error::UnusableBucketFile {
                name,
                error: pli_engine::BucketFileError::UnknownKeyType(9),
            } if name == "bucket-000001"
        ));
        assert!(error.to_string().contains("bucket-000001"));
    }

    #[test]
    fn the_store_writes_bucket_files_of_version_3_with_u64_keys() {
        let folder = folder();
        closed_store(&folder);
        for name in ["bucket-000001", "bucket-000002"] {
            let bytes = fs::read(folder.path().join(name)).expect("read the bucket file");
            assert_eq!(&bytes[..8], b"PLIBUCKT");
            assert_eq!(bytes[8..12], [3, 0, 0, 0]);
            assert_eq!(bytes[12], 1);
        }
    }

    #[test]
    fn open_refuses_a_list_that_names_a_missing_bucket_file() {
        let folder = folder();
        closed_store(&folder);
        fs::remove_file(folder.path().join("bucket-000001")).expect("remove a bucket file");
        let error = refused(&folder);
        assert!(matches!(&error, Error::MissingBucketFile(name) if name == "bucket-000001"));
    }

    /// The records of the log in the folder.
    fn logged(folder: &tempfile::TempDir) -> Vec<LogRecord> {
        let contents = read_log(folder.path().join(LOG_FILE_NAME)).expect("read the log");
        assert!(!contents.damaged_end);
        contents.records
    }

    fn put_record(key: u64, sequence: u64, value: &[u8]) -> LogRecord {
        LogRecord::Put {
            key,
            sequence,
            value: value.to_vec(),
        }
    }

    /// The bytes of the log file of a store.
    fn log_bytes(folder: &tempfile::TempDir) -> Vec<u8> {
        fs::read(folder.path().join(LOG_FILE_NAME)).expect("read the log")
    }

    /// The length of a log with no record: its header.
    const EMPTY_LOG_LEN: usize = 13;

    #[test]
    fn a_store_dropped_without_close_has_what_was_written_since_it_was_opened() {
        let folder = folder();
        closed_store(&folder);
        let store = open_with_capacity(&folder, 2);
        store.put(10, b"kept").expect("put");
        store.put(70, b"v70").expect("put");
        store.put(80, b"v80").expect("put");
        drop(store);
        // The bucket file of the first two entries is there. The list is
        // the old one and does not name it.
        assert_eq!(entries_of(&folder, "bucket-000003"), [(10, 4), (70, 5)]);
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        assert_eq!(list.expect("a list").next_bucket_id, 3);

        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_records_applied, 3);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[
                (10, "kept"),
                (20, "v20"),
                (30, "v30"),
                (70, "v70"),
                (80, "v80")
            ])
        );
        // The file was written again from the log, as it was, and the store
        // goes on where it stopped: the entry of key 80 is in memory, and
        // the next ids and sequence numbers follow.
        assert_eq!(entries_of(&folder, "bucket-000003"), [(10, 4), (70, 5)]);
        assert_eq!(store.state().next_bucket_id, 4);
        assert_eq!(store.state().last_sequence, 6);
        assert_eq!(store.state().open.bucket(0).len(), 1);
        store.put(40, b"v40").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000004"), [(80, 6), (40, 7)]);
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.counts().log_records_applied, 0);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 6);
    }

    #[test]
    fn a_put_and_a_delete_are_in_the_log_before_they_return() {
        let folder = folder();
        let store = open(&folder);
        assert_eq!(all_files(&folder), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        assert_eq!(logged(&folder), []);
        store.put(5, b"five").expect("put");
        assert_eq!(logged(&folder), [put_record(5, 1, b"five")]);
        store.delete(5).expect("delete");
        store.put(6, b"").expect("put");
        let delete = LogRecord::Delete {
            key: 5,
            sequence: 2,
        };
        assert_eq!(
            logged(&folder),
            [put_record(5, 1, b"five"), delete, put_record(6, 3, b"")]
        );
    }

    #[test]
    fn a_write_adds_exactly_its_record_to_the_end_of_the_log() {
        // The bytes of one record: 8 of length and checksum, 17 of kind, key
        // and sequence number, and the value.
        let folder = folder();
        let store = open(&folder);
        store.put(5, b"five").expect("put");
        let one = log_bytes(&folder);
        assert_eq!(one.len(), EMPTY_LOG_LEN + 8 + 17 + 4);
        store.delete(5).expect("delete");
        let two = log_bytes(&folder);
        assert_eq!(two.len(), one.len() + 8 + 17);
        assert_eq!(two[..one.len()], one[..]);
    }

    #[test]
    fn a_write_that_cannot_be_logged_returns_the_error_and_changes_nothing() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        let log_before = log_bytes(&folder);

        store.writer().fail_next_log_write = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        store.writer().fail_next_log_write = true;
        assert!(matches!(store.delete(1), Err(Error::Io(_))));
        // Nothing is in the log, in memory or on disk, and no sequence
        // number was used.
        assert_eq!(log_bytes(&folder), log_before);
        assert_eq!(store.state().last_sequence, 1);
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
        assert_eq!(store.get(&2).expect("get"), None);

        // The next write gets the sequence number the failed one had.
        store.put(3, b"three").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000001"), [(1, 1), (3, 2)]);
        drop(store);
        let store = open(&folder);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "one"), (3, "three")])
        );
    }

    /// A store with buckets of `bucket_capacity` entries that forces every
    /// write to disk.
    fn open_with_sync_writes(folder: &tempfile::TempDir, bucket_capacity: usize) -> Store {
        let options = Options {
            bucket_capacity,
            sync_writes: true,
            ..Options::default()
        };
        Store::open_with(folder.path(), options).expect("open the store")
    }

    #[test]
    fn without_sync_writes_no_write_forces_the_log_to_disk() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_forced_to_disk, 0);
        for key in 0..5 {
            store.put(key, b"value").expect("put");
        }
        store.delete(3).expect("delete");
        assert_eq!(store.counts().log_forced_to_disk, 0);
    }

    #[test]
    fn with_sync_writes_every_put_and_delete_forces_the_log_to_disk_once() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 2);
        assert_eq!(store.counts().log_forced_to_disk, 0);
        store.put(1, b"one").expect("put");
        assert_eq!(store.counts().log_forced_to_disk, 1);
        // The record was in the log when it was forced.
        assert_eq!(logged(&folder), [put_record(1, 1, b"one")]);
        store.delete(1).expect("delete");
        assert_eq!(store.counts().log_forced_to_disk, 2);
        // A write that fills a bucket, which is written to disk, counts
        // once like any other, and a get and a scan count nothing.
        store.put(2, b"two").expect("put");
        store.put(3, b"three").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        store.get(&2).expect("get");
        store.scan(range(0, u64::MAX)).expect("scan");
        assert_eq!(store.counts().log_forced_to_disk, 4);
    }

    #[test]
    fn the_count_of_forcings_starts_at_0_when_a_store_is_opened() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 4);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        drop(store);
        // The two records are applied from the log, which forces nothing.
        let store = open_with_sync_writes(&folder, 4);
        assert_eq!(store.counts().log_records_applied, 2);
        assert_eq!(store.counts().log_forced_to_disk, 0);
        store.put(3, b"three").expect("put");
        assert_eq!(store.counts().log_forced_to_disk, 1);
        // The setting is that of the open, not of the folder.
        store.close().expect("close");
        let store = open_with_capacity(&folder, 4);
        store.put(4, b"four").expect("put");
        assert_eq!(store.counts().log_forced_to_disk, 0);
    }

    #[test]
    fn a_save_point_is_not_counted_as_a_forcing_for_a_write() {
        let folder = folder();
        let options = Options {
            max_log_bytes: 103,
            sync_writes: true,
            ..Options::default()
        };
        let store = Store::<u64>::open_with(folder.path(), options).expect("open the store");
        // Records of 30 bytes: the fourth leaves the log past 103 bytes,
        // and the store makes a save point.
        for key in 0..4 {
            store.put(key, b"12345").expect("put");
        }
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        assert_eq!(store.counts().log_forced_to_disk, 4);
    }

    #[test]
    fn a_write_that_cannot_be_logged_forces_nothing() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 2);
        store.put(1, b"one").expect("put");
        store.writer().fail_next_log_write = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        assert_eq!(store.counts().log_forced_to_disk, 1);
    }

    #[test]
    fn a_write_whose_forcing_fails_returns_the_error_and_is_in_the_log_and_the_store() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 4);
        store.put(1, b"one").expect("put");

        store.writer().fail_next_log_sync = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        // The forcing that failed is not counted. The record is in the log,
        // so the entry is in the store, and its sequence number is used.
        assert_eq!(store.counts().log_forced_to_disk, 1);
        assert_eq!(
            logged(&folder),
            [put_record(1, 1, b"one"), put_record(2, 2, b"two")]
        );
        assert_eq!(store.get(&2).expect("get"), Some(b"two".to_vec()));
        assert_eq!(store.state().last_sequence, 2);
    }

    #[test]
    fn after_a_forcing_that_failed_every_later_write_is_refused_and_changes_nothing() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 4);
        store.put(1, b"one").expect("put");
        store.writer().fail_next_log_sync = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        let log_before = log_bytes(&folder);

        // The forcing itself would work again, and still no write is taken:
        // the log on disk may have a hole where the record of key 2 is.
        for _ in 0..2 {
            assert!(matches!(store.put(3, b"three"), Err(Error::LogNotForced)));
            assert!(matches!(store.delete(1), Err(Error::LogNotForced)));
        }
        assert_eq!(log_bytes(&folder), log_before);
        assert_eq!(store.counts().log_forced_to_disk, 1);
        assert_eq!(store.state().last_sequence, 2);
        // Reading goes on.
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
        assert_eq!(store.get(&3).expect("get"), None);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "one"), (2, "two")])
        );
    }

    #[test]
    fn a_save_point_after_a_forcing_that_failed_lets_the_store_write_again() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 4);
        store.put(1, b"one").expect("put");
        store.writer().fail_next_log_sync = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        assert!(matches!(store.put(3, b"three"), Err(Error::LogNotForced)));

        // The save point puts both entries into a bucket file that is
        // forced to disk, and empties the log.
        store.save_point(&mut store.writer()).expect("a save point");
        assert_eq!(entries_of(&folder, "bucket-000001"), [(1, 1), (2, 2)]);
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        store.put(3, b"three").expect("put");
        assert_eq!(store.counts().log_forced_to_disk, 2);
        assert_eq!(logged(&folder), [put_record(3, 3, b"three")]);
    }

    #[test]
    fn a_store_closed_after_a_forcing_that_failed_has_the_write_and_takes_new_ones() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 4);
        store.put(1, b"one").expect("put");
        store.writer().fail_next_log_sync = true;
        assert!(matches!(store.put(2, b"two"), Err(Error::Io(_))));
        store.close().expect("close");

        let store = open_with_sync_writes(&folder, 4);
        store.put(3, b"three").expect("put");
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "one"), (2, "two"), (3, "three")])
        );
    }

    #[test]
    fn open_with_sync_writes_makes_a_save_point_when_the_log_holds_records() {
        // The store before may have failed to force these records to disk,
        // with or without the option, so no new record is put behind them.
        for sync_writes_before in [false, true] {
            let folder = folder();
            let store = if sync_writes_before {
                open_with_sync_writes(&folder, 4)
            } else {
                open_with_capacity(&folder, 4)
            };
            store.put(1, b"one").expect("put");
            store.put(2, b"two").expect("put");
            if sync_writes_before {
                store.writer().fail_next_log_sync = true;
                assert!(matches!(store.put(3, b"three"), Err(Error::Io(_))));
            } else {
                store.put(3, b"three").expect("put");
            }
            drop(store);
            assert_eq!(logged(&folder).len(), 3);
            assert_eq!(files(&folder), [] as [&str; 0]);

            let store = open_with_sync_writes(&folder, 4);
            // The records were applied, and then went into a bucket file
            // that the list names. The log is empty.
            assert_eq!(store.counts().log_records_applied, 3);
            assert_eq!(store.counts().log_forced_to_disk, 0);
            assert_eq!(files(&folder), ["bucket-000001", store_list::FILE_NAME]);
            assert_eq!(
                entries_of(&folder, "bucket-000001"),
                [(1, 1), (2, 2), (3, 3)]
            );
            assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
            store.put(4, b"four").expect("put");
            assert_eq!(store.counts().log_forced_to_disk, 1);
            assert_eq!(logged(&folder), [put_record(4, 4, b"four")]);
            assert_eq!(
                store.scan(range(0, u64::MAX)).expect("scan"),
                pairs(&[(1, "one"), (2, "two"), (3, "three"), (4, "four")])
            );
        }
    }

    #[test]
    fn open_makes_no_save_point_for_an_empty_log_or_without_sync_writes() {
        let folder = folder();
        drop(open_with_sync_writes(&folder, 4));
        drop(open_with_sync_writes(&folder, 4));
        assert_eq!(all_files(&folder), [LOCK_FILE_NAME, LOG_FILE_NAME]);

        let store = open_with_capacity(&folder, 4);
        store.put(1, b"one").expect("put");
        drop(store);
        drop(open_with_capacity(&folder, 4));
        assert_eq!(all_files(&folder), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        assert_eq!(logged(&folder), [put_record(1, 1, b"one")]);
    }

    /// The folders forced to disk on this thread since the last call.
    fn folders_forced() -> Vec<PathBuf> {
        FOLDERS_FORCED.with(|forced| mem::take(&mut *forced.borrow_mut()))
    }

    #[test]
    fn open_with_sync_writes_forces_the_folder_of_the_log_to_disk_at_every_open() {
        let folder = folder();
        folders_forced();
        // A new store: the log file is created.
        let store = open_with_sync_writes(&folder, 4);
        assert_eq!(folders_forced(), [folder.path()]);
        // No write forces the folder again, and none is counted.
        store.put(1, b"one").expect("put");
        assert_eq!(folders_forced(), [] as [&Path; 0]);
        assert_eq!(store.counts().log_forced_to_disk, 1);
        store.close().expect("close");
        folders_forced();

        // A store with a log that an open without the option may have
        // created: forced again, before any write, and not counted.
        let store = open_with_sync_writes(&folder, 4);
        assert_eq!(folders_forced(), [folder.path()]);
        assert_eq!(store.counts().log_forced_to_disk, 0);
    }

    #[test]
    fn open_without_sync_writes_forces_no_folder_to_disk() {
        let folder = folder();
        folders_forced();
        let store = open_with_capacity(&folder, 4);
        store.put(1, b"one").expect("put");
        drop(store);
        drop(open_with_capacity(&folder, 4));
        let missing = folder.path().join("a").join("b");
        drop(Store::<u64>::open(&missing).expect("open the store"));
        assert_eq!(folders_forced(), [] as [&Path; 0]);
    }

    #[test]
    fn open_with_sync_writes_forces_the_folders_above_the_ones_it_created() {
        let folder = folder();
        let path = folder.path().join("a").join("b");
        let options = Options {
            sync_writes: true,
            ..Options::default()
        };
        folders_forced();
        drop(Store::<u64>::open_with(&path, options).expect("open the store"));
        // The store's folder for the log, then the folder above each
        // folder that was created: above `b`, and above `a`.
        assert_eq!(
            folders_forced(),
            [
                path.as_path(),
                folder.path().join("a").as_path(),
                folder.path()
            ]
        );
        // The folders are there now, so only the store's folder is forced.
        drop(Store::<u64>::open_with(&path, options).expect("open the store"));
        assert_eq!(folders_forced(), [path.as_path()]);
    }

    #[test]
    fn the_folder_above_a_path_of_one_name_is_the_current_folder() {
        assert_eq!(folder_above(Path::new("store")), Path::new("."));
        assert_eq!(folder_above(Path::new("data/store")), Path::new("data"));
        assert_eq!(folder_above(Path::new("/store")), Path::new("/"));
        assert_eq!(folder_above(Path::new("/")), Path::new("."));
    }

    #[test]
    fn dropping_a_store_makes_no_save_point() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        for key in [10u64, 20, 30] {
            store.put(key, b"value").expect("put");
        }
        drop(store);
        // No list, no file of the open bucket, and the log holds all three.
        assert_eq!(
            all_files(&folder),
            ["bucket-000001", LOCK_FILE_NAME, LOG_FILE_NAME]
        );
        assert_eq!(logged(&folder).len(), 3);
    }

    #[test]
    fn close_is_a_save_point_and_leaves_an_empty_log() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        for key in [10u64, 20, 30] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(logged(&folder).len(), 3);
        store.close().expect("close");
        assert_eq!(
            all_files(&folder),
            [
                "bucket-000001",
                "bucket-000002",
                LOCK_FILE_NAME,
                store_list::FILE_NAME,
                LOG_FILE_NAME
            ]
        );
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        assert_eq!(logged(&folder), []);
        assert_eq!(open(&folder).counts().log_records_applied, 0);
    }

    /// A store with a capacity of 4, up to 2 open buckets and this limit of
    /// the log.
    fn open_with_log_limit(folder: &tempfile::TempDir, max_log_bytes: u64) -> Store {
        let options = Options {
            bucket_capacity: 4,
            max_open_buckets: 2,
            max_log_bytes,
            ..Options::default()
        };
        Store::open_with(folder.path(), options).expect("open the store")
    }

    #[test]
    fn the_store_makes_a_save_point_when_the_log_has_grown_past_the_limit() {
        // A put with a value of 5 bytes is a record of 30 bytes. With the
        // header of 13 bytes, the log is 103 bytes after three of them, and
        // 133 after four.
        let folder = folder();
        let store = open_with_log_limit(&folder, 103);
        for key in [10u64, 20, 30] {
            store.put(key, b"value").expect("put");
        }
        // At the limit, not past it: no save point.
        assert_eq!(log_bytes(&folder).len(), 103);
        assert_eq!(all_files(&folder), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        assert_eq!(store.writer().buckets_at_save_point, 0);

        // The fourth put fills the bucket, which is flushed and split, and
        // leaves the log past the limit: the save point writes the list and
        // starts the log again.
        store.put(40, b"value").expect("put");
        assert_eq!(
            all_files(&folder),
            [
                "bucket-000001",
                LOCK_FILE_NAME,
                store_list::FILE_NAME,
                LOG_FILE_NAME
            ]
        );
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        assert_eq!(store.writer().buckets_at_save_point, 1);
        let expected = StoreList {
            buckets: vec![(BucketId(1), range(10, 40))],
            open_starts: vec![30],
            next_bucket_id: 2,
            next_sequence: 5,
        };
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        assert_eq!(list, Some(expected));

        // Four more puts, two for each open bucket: the save point writes
        // both open buckets, though neither is full, and they stay open
        // with their ranges.
        for key in [1u64, 50, 2, 60] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(entries_of(&folder, "bucket-000002"), [(1, 5), (2, 7)]);
        assert_eq!(entries_of(&folder, "bucket-000003"), [(50, 6), (60, 8)]);
        assert_eq!(owned(&store), [range(0, 29), range(30, u64::MAX)]);
        assert!(store.state().open.buckets().iter().all(Bucket::is_empty));
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        assert!(store.written_since_save_point(&store.writer()).is_empty());
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        let list = list.expect("a list");
        assert_eq!((list.next_bucket_id, list.next_sequence), (4, 9));
        assert_eq!(list.buckets.len(), 3);

        // The store works on after its save points, and a drop loses
        // nothing: one record is in the log, the rest in the list.
        store.put(3, b"three").expect("put");
        drop(store);
        let store = open_with_log_limit(&folder, 103);
        assert_eq!(store.counts().log_records_applied, 1);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 9);
        assert_eq!(store.get(&3).expect("get"), Some(b"three".to_vec()));
    }

    #[test]
    fn a_log_size_of_zero_is_refused() {
        let folder = folder();
        let options = Options {
            max_log_bytes: 0,
            ..Options::default()
        };
        let result = Store::<u64>::open_with(folder.path(), options);
        assert!(matches!(result, Err(Error::ZeroMaxLogBytes)));
        assert_eq!(all_files(&folder), [] as [&str; 0]);
    }

    #[test]
    fn open_applies_the_log_of_a_store_that_never_made_a_save_point() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 2);
        // The first two fill a bucket, whose range is split at 20.
        for key in [10u64, 20, 5, 30] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        store.delete(10).expect("delete");
        let ranges = owned(&store);
        drop(store);
        assert_eq!(
            all_files(&folder),
            [
                "bucket-000001",
                "bucket-000002",
                LOCK_FILE_NAME,
                LOG_FILE_NAME
            ]
        );
        let log_before = log_bytes(&folder);

        let store = open_with_buckets(&folder, 2, 2);
        assert_eq!(store.counts().log_records_applied, 5);
        // Everything is as it was when the store was dropped: the files,
        // the ranges, the entry in memory, the ids and sequence numbers.
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(entries_of(&folder, "bucket-000001"), [(10, 1), (20, 2)]);
        assert_eq!(entries_of(&folder, "bucket-000002"), [(5, 3), (10, 5)]);
        assert_eq!(owned(&store), ranges);
        assert_eq!(store.state().open.bucket(1).len(), 1);
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 5);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(5, "v5"), (20, "v20"), (30, "v30")])
        );
        // The log is kept, and no record was added to it again. New records
        // follow it.
        assert_eq!(log_bytes(&folder), log_before);
        store.put(40, b"v40").expect("put");
        assert_eq!(logged(&folder).len(), 6);
        assert_eq!(logged(&folder)[5], put_record(40, 6, b"v40"));
        assert_eq!(entries_of(&folder, "bucket-000003"), [(30, 4), (40, 6)]);
    }

    #[test]
    fn open_leaves_out_the_records_below_the_next_sequence_number_of_the_list() {
        // A store that stopped inside a save point, after the list was
        // written and before the log was started again: the new list, and
        // the log as it was before the close.
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        for key in [10u64, 30, 20] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        let log_before = log_bytes(&folder);
        store.close().expect("close");
        fs::write(folder.path().join(LOG_FILE_NAME), &log_before).expect("put the log back");
        let before = contents(&folder);

        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_records_applied, 0);
        assert_eq!(contents(&folder), before);
        assert!(store.state().open.bucket(0).is_empty());
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 3);

        // New records follow the old ones, and only they are applied.
        store.put(40, b"v40").expect("put");
        drop(store);
        assert_eq!(logged(&folder).len(), 4);
        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_records_applied, 1);
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(10, "v10"), (20, "v20"), (30, "v30"), (40, "v40")])
        );
    }

    #[test]
    fn open_removes_the_bucket_files_the_list_does_not_name_and_no_other_file() {
        let folder = folder();
        closed_store(&folder);
        let store = open_with_capacity(&folder, 1);
        store.put(40, b"v40").expect("put");
        store.put(50, b"v50").expect("put");
        drop(store);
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
        // Names close to the names of bucket files, which the store never
        // gives one, and a folder with the name of a bucket file.
        let not_ours = [
            "bucket-7",
            "bucket-0000007",
            "bucket-000007.bak",
            "bucket-99999999999999999999999",
        ];
        for name in not_ours {
            fs::write(folder.path().join(name), b"mine").expect("write a file");
        }
        fs::create_dir(folder.path().join("bucket-000009")).expect("create a folder");

        // Opened with a larger capacity, the store does not write the two
        // files again: its two entries wait in the open bucket.
        let store = open_with_capacity(&folder, 4);
        assert_eq!(store.counts().log_records_applied, 2);
        let mut expected = vec![
            "bucket-000001",
            "bucket-000002",
            "bucket-000009",
            LOCK_FILE_NAME,
            store_list::FILE_NAME,
            LOG_FILE_NAME,
        ];
        expected.extend(not_ours);
        expected.sort_unstable();
        assert_eq!(all_files(&folder), expected);
        for name in not_ours {
            assert_eq!(fs::read(folder.path().join(name)).expect("read"), b"mine");
        }
        assert_eq!(store.state().open.bucket(0).len(), 2);
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 5);
    }

    #[test]
    fn no_bucket_id_is_used_twice_after_a_recovery() {
        let folder = folder();
        closed_store(&folder);
        let store = open_with_capacity(&folder, 2);
        for key in [40u64, 50, 60, 70, 80] {
            store.put(key, b"value").expect("put");
        }
        drop(store);
        let store = open_with_capacity(&folder, 2);
        for key in [90u64, 100, 110] {
            store.put(key, b"value").expect("put");
        }
        // Six files, each with its own entries, and the ids in a row.
        let ids: Vec<u64> = store.state().buckets.iter().map(|&(id, _)| id.0).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5, 6]);
        assert_eq!(store.state().next_bucket_id, 7);
        assert_eq!(entries_of(&folder, "bucket-000003"), [(40, 4), (50, 5)]);
        assert_eq!(entries_of(&folder, "bucket-000004"), [(60, 6), (70, 7)]);
        assert_eq!(entries_of(&folder, "bucket-000005"), [(80, 8), (90, 9)]);
        assert_eq!(entries_of(&folder, "bucket-000006"), [(100, 10), (110, 11)]);
        store.close().expect("close");
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        let list = list.expect("a list");
        assert_eq!((list.next_bucket_id, list.next_sequence), (7, 12));
    }

    #[test]
    fn open_cuts_a_damaged_end_off_the_log_and_new_records_follow_it() {
        let folder = folder();
        let store = open(&folder);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        let whole = log_bytes(&folder);
        store.put(3, b"three").expect("put");
        drop(store);
        // The last record is cut short: a crash in the middle of its write.
        let cut = log_bytes(&folder);
        let log = folder.path().join(LOG_FILE_NAME);
        fs::write(&log, &cut[..cut.len() - 3]).expect("cut the log");

        let store = open(&folder);
        assert_eq!(store.counts().log_records_applied, 2);
        assert_eq!(log_bytes(&folder), whole);
        assert_eq!(store.get(&3).expect("get"), None);
        assert_eq!(store.state().last_sequence, 2);
        store.put(4, b"four").expect("put");
        drop(store);
        assert_eq!(logged(&folder)[2], put_record(4, 3, b"four"));
        let store = open(&folder);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "one"), (2, "two"), (4, "four")])
        );
    }

    /// A store that was dropped with a list, a log of two records, a bucket
    /// file the list does not name and a leftover temporary file.
    fn dropped_store(folder: &tempfile::TempDir) {
        closed_store(folder);
        let store = open_with_capacity(folder, 2);
        store.put(40, b"v40").expect("put");
        store.put(50, b"v50").expect("put");
        drop(store);
        fs::write(folder.path().join("bucket-000004.tmp"), b"half").expect("a leftover");
        assert_eq!(
            all_files(folder),
            [
                "bucket-000001",
                "bucket-000002",
                "bucket-000003",
                "bucket-000004.tmp",
                LOCK_FILE_NAME,
                store_list::FILE_NAME,
                LOG_FILE_NAME
            ]
        );
    }

    #[test]
    fn open_refuses_a_log_with_a_wrong_marker_and_changes_nothing() {
        let folder = folder();
        dropped_store(&folder);
        let log = folder.path().join(LOG_FILE_NAME);
        let mut bytes = fs::read(&log).expect("read the log");
        bytes[0] ^= 0x01;
        fs::write(&log, &bytes).expect("write the log");
        let error = refused(&folder);
        assert!(matches!(error, Error::Log(LogError::BadMarker)));
        assert_eq!(
            error.to_string(),
            "the log of the store: the file is not a log file"
        );
    }

    #[test]
    fn open_refuses_a_log_with_an_unknown_version_and_changes_nothing() {
        let folder = folder();
        dropped_store(&folder);
        let log = folder.path().join(LOG_FILE_NAME);
        let mut bytes = fs::read(&log).expect("read the log");
        bytes[8..12].copy_from_slice(&3u32.to_le_bytes());
        fs::write(&log, &bytes).expect("write the log");
        let error = refused(&folder);
        assert!(matches!(error, Error::Log(LogError::UnknownVersion(3))));
        assert_eq!(
            error.to_string(),
            "the log of the store: the log file has the unknown version 3"
        );
    }

    #[test]
    fn open_refuses_a_log_of_another_key_type_and_changes_nothing() {
        // The store holds `u64` keys. The key type of a log of version 2 is
        // the byte after its version.
        let folder = folder();
        dropped_store(&folder);
        let log = folder.path().join(LOG_FILE_NAME);
        let mut bytes = fs::read(&log).expect("read the log");
        assert_eq!(bytes[8..13], [2, 0, 0, 0, KeyType::U64.tag()]);
        bytes[12] = KeyType::Text.tag();
        fs::write(&log, &bytes).expect("write the log");
        let error = refused(&folder);
        assert!(matches!(
            error,
            Error::Log(LogError::WrongKeyType {
                file: KeyType::Text,
                expected: KeyType::U64
            })
        ));
        assert_eq!(
            error.to_string(),
            "the log of the store: the log file holds keys of the type text, \
             and keys of the type u64 were expected"
        );

        bytes[12] = 9;
        fs::write(&log, &bytes).expect("write the log");
        let error = refused(&folder);
        assert!(matches!(error, Error::Log(LogError::UnknownKeyType(9))));
        assert_eq!(
            error.to_string(),
            "the log of the store: the log file has the unknown key type 9"
        );
    }

    #[test]
    fn open_that_fails_on_the_list_changes_nothing_in_a_folder_with_a_log() {
        let folder = folder();
        dropped_store(&folder);
        let list = folder.path().join(store_list::FILE_NAME);
        let mut bytes = fs::read(&list).expect("read the list");
        bytes[20] ^= 0x01;
        fs::write(&list, &bytes).expect("write the list");
        assert!(matches!(refused(&folder), Error::StoreList(_)));

        // A list that names a missing bucket file: the bucket file that the
        // list does not name, the leftover and the log stay as they are.
        bytes[20] ^= 0x01;
        fs::write(&list, &bytes).expect("write the list");
        fs::remove_file(folder.path().join("bucket-000002")).expect("remove a bucket file");
        assert!(matches!(refused(&folder), Error::MissingBucketFile(_)));
    }

    #[test]
    fn a_store_closed_before_the_store_had_a_log_opens_as_before() {
        let folder = folder();
        closed_store(&folder);
        remove_log(&folder);
        let before = contents(&folder);

        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_records_applied, 0);
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 3);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(10, "v10"), (20, "v20"), (30, "v30")])
        );
        // The folder is as it was, with a new, empty log.
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
        assert_folder_is_as_before_with_a_log(&folder, &before);
        // From here its writes survive a drop.
        store.put(40, b"v40").expect("put");
        drop(store);
        let store = open_with_capacity(&folder, 2);
        assert_eq!(store.counts().log_records_applied, 1);
        assert_eq!(store.get(&40).expect("get"), Some(b"v40".to_vec()));
    }

    /// Fails unless the folder holds `before` and the log, and nothing else.
    fn assert_folder_is_as_before_with_a_log(
        folder: &tempfile::TempDir,
        before: &[(String, Vec<u8>)],
    ) {
        let mut now = contents(folder);
        now.retain(|(name, _)| name != LOG_FILE_NAME);
        assert_eq!(now, before);
    }

    #[test]
    fn bucket_id_of_takes_only_the_names_the_store_gives_a_bucket_file() {
        assert_eq!(bucket_id_of("bucket-000001"), Some(BucketId(1)));
        assert_eq!(bucket_id_of("bucket-123456789"), Some(BucketId(123456789)));
        for name in [
            "bucket-",
            "bucket-1",
            "bucket-00001",
            "bucket-0000001",
            "bucket-+00001",
            "bucket-00000x",
            "bucket-000001.tmp",
            "bucket-99999999999999999999999",
            "other-000001",
            "store-list",
            "store-log",
        ] {
            assert_eq!(bucket_id_of(name), None, "{name}");
        }
    }

    #[test]
    fn open_uses_the_default_bucket_capacity() {
        let folder = folder();
        let store = open(&folder);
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
        let result = Store::<u64>::open_with(folder.path(), options);
        assert!(matches!(result, Err(Error::ZeroBucketCapacity)));
    }

    #[test]
    fn no_file_is_written_before_the_bucket_is_full() {
        let folder = folder();
        let store = open_with_capacity(&folder, 3);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
    }

    #[test]
    fn one_file_is_written_exactly_when_the_bucket_is_full() {
        let folder = folder();
        let store = open_with_capacity(&folder, 3);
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
        let store = open_with_capacity(&folder, 2);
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
        let store = open_with_capacity(&folder, 2);
        store.put(10, b"a").expect("put");
        assert!(store.state().index.is_empty());
        store.put(20, b"b").expect("put");
        store.put(15, b"c").expect("put");
        store.put(40, b"d").expect("put");
        assert_eq!(store.state().index.len(), 2);
        assert!(store.state().open.bucket(0).is_empty());

        let search = |low, high| {
            store
                .state()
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
        let store = open_with_capacity(&folder, 2);
        store.put(10, b"in a file").expect("put");
        store.put(30, b"in a file too").expect("put");
        store.put(20, b"in memory").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);

        assert_eq!(store.get(&20).expect("get"), Some(b"in memory".to_vec()));
        assert_eq!(store.get(&10).expect("get"), Some(b"in a file".to_vec()));
        assert_eq!(
            store.get(&30).expect("get"),
            Some(b"in a file too".to_vec())
        );
        // Outside every range, and inside the range of the file.
        assert_eq!(store.get(&99).expect("get"), None);
        assert_eq!(store.get(&15).expect("get"), None);
    }

    #[test]
    fn get_returns_the_value_with_the_highest_sequence_number() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        // Old value in a file, new value in memory.
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(store.get(&1).expect("get"), Some(b"new".to_vec()));
        // Old and new value in two files, nothing in memory.
        store.put(3, b"three").expect("put");
        assert_eq!(files(&folder).len(), 2);
        assert_eq!(store.get(&1).expect("get"), Some(b"new".to_vec()));
        assert_eq!(store.get(&2).expect("get"), Some(b"two".to_vec()));
        // Old and new value in the same file.
        store.put(2, b"second").expect("put");
        store.put(2, b"third").expect("put");
        assert_eq!(files(&folder).len(), 3);
        assert_eq!(store.get(&2).expect("get"), Some(b"third".to_vec()));
    }

    /// Which values of `key` a bucket file holds, in arrival order.
    fn values_in_file(folder: &tempfile::TempDir, name: &str, key: u64) -> Vec<Vec<u8>> {
        read_bucket_file::<u64>(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .filter(|entry| *entry.key() == key)
            .map(|entry| entry.value().expect("a put").to_vec())
            .collect()
    }

    #[test]
    fn the_newest_value_wins_when_old_and_new_are_in_the_open_bucket() {
        let folder = folder();
        let store = open_with_capacity(&folder, 4);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(store.state().open.bucket(0).len(), 3);
        assert_eq!(store.get(&1).expect("get"), Some(b"new".to_vec()));
        assert_eq!(store.get(&2).expect("get"), Some(b"two".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_the_old_is_in_a_file_and_the_new_in_the_open_bucket() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(values_in_file(&folder, "bucket-000001", 1), [b"old"]);
        let newest = store.state().open.bucket(0).get(&1).cloned();
        let newest = newest.expect("an entry");
        assert_eq!((newest.value(), newest.sequence()), (Some(&b"new"[..]), 3));
        assert_eq!(store.get(&1).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_old_and_new_are_in_different_files() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"old").expect("put");
        store.put(2, b"two").expect("put");
        store.put(1, b"new").expect("put");
        store.put(3, b"three").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(values_in_file(&folder, "bucket-000001", 1), [b"old"]);
        assert_eq!(values_in_file(&folder, "bucket-000002", 1), [b"new"]);
        assert!(store.state().open.bucket(0).is_empty());
        assert_eq!(store.get(&1).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_the_file_with_the_old_value_has_the_wider_range() {
        // The file of the new value is not the last one the index names, and
        // the open bucket holds other keys.
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(5, b"old").expect("put");
        store.put(9, b"nine").expect("put");
        store.put(5, b"new").expect("put");
        store.put(6, b"six").expect("put");
        store.put(0, b"zero").expect("put");
        store.put(7, b"seven").expect("put");
        store.put(4, b"four").expect("put");
        assert_eq!(files(&folder).len(), 3);
        assert_eq!(store.get(&5).expect("get"), Some(b"new".to_vec()));
    }

    #[test]
    fn the_newest_value_wins_when_a_key_is_put_many_times_across_many_flushes() {
        let folder = folder();
        let store = open_with_capacity(&folder, 3);
        // Key 7 is put 50 times, and another key follows every second put.
        // With a capacity of 3 every bucket holds key 7, another key and
        // key 7 again, so each file has two values of key 7.
        for round in 0..50u64 {
            let value = format!("round {round}").into_bytes();
            store.put(7, &value).expect("put");
            assert_eq!(store.get(&7).expect("get"), Some(value.clone()));
            if round % 2 == 0 {
                store.put(100 + round, b"other").expect("put");
            }
            assert_eq!(store.get(&7).expect("get"), Some(value));
        }
        // 75 entries: 25 files, each with two values of key 7.
        let names = files(&folder);
        assert_eq!(names.len(), 25);
        for name in &names {
            assert_eq!(values_in_file(&folder, name, 7).len(), 2);
        }
        assert_eq!(store.get(&7).expect("get"), Some(b"round 49".to_vec()));
    }

    #[test]
    fn flushed_entries_are_read_from_their_file_not_from_memory() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.put(9, b"nine").expect("put");
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));

        // Without the file the flushed entries are gone, the others are not.
        std::fs::remove_file(folder.path().join("bucket-000001")).expect("remove the file");
        assert!(matches!(store.get(&1), Err(Error::BucketFile(_))));
        assert!(matches!(store.get(&2), Err(Error::BucketFile(_))));
        assert_eq!(store.get(&9).expect("get"), Some(b"nine".to_vec()));
    }

    #[test]
    fn with_a_capacity_of_1_every_put_writes_a_file() {
        let folder = folder();
        let store = open_with_capacity(&folder, 1);
        store.put(7, b"seven").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        store.put(3, b"three").expect("put");
        store.put(7, b"seven again").expect("put");
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", "bucket-000003"]
        );
        assert!(store.state().open.bucket(0).is_empty());

        assert_eq!(store.get(&7).expect("get"), Some(b"seven again".to_vec()));
        assert_eq!(store.get(&3).expect("get"), Some(b"three".to_vec()));
        assert_eq!(store.get(&5).expect("get"), None);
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
        let store = open_with_capacity(folder, 2);
        for key in [10u64, 30, 20, 50, 40] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        assert_eq!(files(folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(store.state().open.bucket(0).len(), 1);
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
        let store = open(&folder);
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
        let store = open_with_capacity(&folder, 2);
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
        assert_eq!(store.state().open.bucket(0).len(), 1);

        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            pairs(&[(1, "new 1"), (2, "new 2"), (3, "new 3"), (5, "five"),])
        );
    }

    #[test]
    fn scan_returns_the_newest_value_when_old_and_new_are_in_the_open_bucket() {
        let folder = folder();
        let store = open_with_capacity(&folder, 4);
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
        let store = open_with_capacity(&folder, 2);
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
        let store = open_with_capacity(&folder, 2);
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
        let state = store.state();
        let starts = state.open.starts();
        let lows = std::iter::once(0).chain(starts.iter().copied());
        let highs = starts.iter().map(|start| start - 1).chain([u64::MAX]);
        lows.zip(highs)
            .map(|(low, high)| range(low, high))
            .collect()
    }

    /// Fails unless the owned ranges cover every key, without overlap.
    fn assert_every_key_has_one_owner(store: &Store) {
        let ranges = owned(store);
        assert_eq!(*ranges.first().expect("an open bucket").low(), 0);
        assert_eq!(*ranges.last().expect("an open bucket").high(), u64::MAX);
        for pair in ranges.windows(2) {
            assert_eq!(*pair[0].high() + 1, *pair[1].low(), "{ranges:?}");
        }
    }

    #[test]
    fn a_new_store_has_one_open_bucket_that_owns_every_key() {
        let folder = folder();
        let store = open(&folder);
        assert_eq!(store.state().open.max_open(), 16);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert_eq!(store.state().open.owner(&0), 0);
        assert_eq!(store.state().open.owner(&u64::MAX), 0);
    }

    #[test]
    fn a_limit_of_zero_open_buckets_is_refused() {
        let folder = folder();
        let options = Options {
            max_open_buckets: 0,
            ..Options::default()
        };
        let result = Store::<u64>::open_with(folder.path(), options);
        assert!(matches!(result, Err(Error::ZeroMaxOpenBuckets)));
    }

    #[test]
    fn a_full_bucket_is_written_and_its_range_is_split_at_the_median() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 3);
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
        assert!(store.state().open.buckets().iter().all(Bucket::is_empty));
        assert_eq!(store.state().next_bucket_id, 2);
    }

    #[test]
    fn a_key_goes_to_the_open_bucket_that_owns_it() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 2);
        for key in [40u64, 10, 30, 20] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(owned(&store), [range(0, 29), range(30, u64::MAX)]);
        assert_eq!(store.state().open.owner(&0), 0);
        assert_eq!(store.state().open.owner(&29), 0);
        assert_eq!(store.state().open.owner(&30), 1);
        assert_eq!(store.state().open.owner(&u64::MAX), 1);

        for key in [29u64, 30, 0, u64::MAX, 5] {
            store.put(key, b"value").expect("put");
        }
        let keys_of = |at: usize| -> Vec<u64> {
            let state = store.state();
            let entries = state.open.bucket(at).entries();
            entries.iter().map(|entry| *entry.key()).collect()
        };
        assert_eq!(keys_of(0), [29, 0, 5]);
        assert_eq!(keys_of(1), [30, u64::MAX]);
        // Nothing was written: no bucket is full.
        assert_eq!(files(&folder), ["bucket-000001"]);

        // Each key is found in its bucket, and a scan reads both.
        for key in [29u64, 30, 0, u64::MAX, 5] {
            assert_eq!(store.get(&key).expect("get"), Some(b"value".to_vec()));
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
        let store = open_with_buckets(&folder, 3, 16);
        for _ in 0..3 {
            store.put(7, b"value").expect("put");
        }
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert!(store.state().open.bucket(0).is_empty());
        // The next full bucket has two keys, and is split.
        for key in [7u64, 7, 9] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(owned(&store), [range(0, 8), range(9, u64::MAX)]);
    }

    #[test]
    fn no_range_is_split_when_the_store_has_the_most_open_buckets() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 3);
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
        assert!(store.state().open.buckets().iter().all(Bucket::is_empty));
    }

    #[test]
    fn with_one_open_bucket_no_range_is_ever_split() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 1);
        for key in [10u64, 20, 30, 40, 50] {
            store.put(key, b"value").expect("put");
            assert_eq!(owned(&store), [range(0, u64::MAX)]);
        }
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
    }

    #[test]
    fn the_owned_ranges_always_cover_every_key_without_overlap() {
        let folder = folder();
        let store = open_with_buckets(&folder, 3, 8);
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
            assert!(store.state().open.count() <= 8);
            for (range, bucket) in owned(&store).iter().zip(store.state().open.buckets()) {
                let entries = bucket.entries();
                assert!(entries.iter().all(|entry| range.contains(entry.key())));
            }
        }
        assert_eq!(store.state().open.count(), 8);
    }

    #[test]
    fn the_index_holds_the_range_of_the_keys_in_a_file_not_the_owned_range() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 2);
        store.put(10, b"a").expect("put");
        store.put(20, b"b").expect("put");
        assert_eq!(owned(&store), [range(0, 19), range(20, u64::MAX)]);
        // The first bucket owned every key, and the second owns 20 and up.
        store.put(50, b"c").expect("put");
        store.put(60, b"d").expect("put");
        assert_eq!(
            store.state().buckets,
            [(BucketId(1), range(10, 20)), (BucketId(2), range(50, 60))]
        );
        assert_eq!(store.state().index.search(&range(0, 9)), []);
        assert_eq!(store.state().index.search(&range(21, 49)), []);
        assert_eq!(store.state().index.search(&range(61, u64::MAX)), []);
        assert_eq!(
            store.state().index.search(&range(20, 50)),
            [BucketId(1), BucketId(2)]
        );
    }

    #[test]
    fn close_writes_every_open_bucket_that_holds_entries_and_the_owned_ranges() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 3);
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
        let list = read_store_list::<u64>(folder.path()).expect("read the list");
        let expected = StoreList {
            buckets: vec![
                (BucketId(1), range(10, 20)),
                (BucketId(2), range(30, 40)),
                (BucketId(3), range(5, 5)),
                (BucketId(4), range(45, 45)),
            ],
            open_starts: vec![20, 40],
            next_bucket_id: 5,
            next_sequence: 7,
        };
        assert_eq!(list, Some(expected));
    }

    #[test]
    fn a_reopened_store_routes_keys_as_before() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 3);
        for key in [10u64, 20, 30, 40, 45, 5] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");

        let store = open_with_buckets(&folder, 2, 3);
        let three = [range(0, 19), range(20, 39), range(40, u64::MAX)];
        assert_eq!(owned(&store), three);
        assert!(store.state().open.buckets().iter().all(Bucket::is_empty));
        store.put(25, b"value").expect("put");
        store.put(19, b"value").expect("put");
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(store.state().open.bucket(1).len(), 1);
        assert_eq!(store.state().open.bucket(2).len(), 0);
        // At the limit a full bucket is written and no range is split.
        store.put(39, b"value").expect("put");
        assert_eq!(entries_of(&folder, "bucket-000005"), [(25, 7), (39, 9)]);
        assert_eq!(owned(&store), three);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 9);
    }

    #[test]
    fn a_store_reopened_with_a_lower_limit_keeps_its_ranges_and_splits_no_more() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 3);
        for key in [10u64, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");

        let store = open_with_buckets(&folder, 2, 1);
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
        let store = open_with_buckets(&folder, 2, 1);
        store.put(10, b"value").expect("put");
        store.put(20, b"value").expect("put");
        store.close().expect("close");

        let store = open_with_buckets(&folder, 2, 2);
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
        // version is 1, no key type follows it, and the checksum follows
        // the bucket files. The store has one open bucket and so no start:
        // the number of open buckets is 8 bytes.
        let list = folder.path().join(store_list::FILE_NAME);
        let bytes = fs::read(&list).expect("read the list");
        let mut old = bytes[..bytes.len() - 8 - 4].to_vec();
        old[8..12].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(old.remove(12), KeyType::U64.tag());
        let checksum = pli_engine::crc32(&old);
        old.extend_from_slice(&checksum.to_le_bytes());
        fs::write(&list, &old).expect("write the list");

        let store = open_with_buckets(&folder, 2, 16);
        assert_eq!(owned(&store), [range(0, u64::MAX)]);
        assert_eq!(store.state().next_bucket_id, 3);
        assert_eq!(store.state().last_sequence, 3);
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
        let store = open_with_capacity(&folder, 2);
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
        store.get(&50).expect("get");
        assert_eq!(counts(&store), (0, 0, 2));
        store.get(&10).expect("get");
        assert_eq!(counts(&store), (1, 0, 2));
        store.get(&20).expect("get");
        assert_eq!(counts(&store), (3, 0, 2));
        store.get(&25).expect("get");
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
        store.get(&25).expect("get");
        assert_eq!(counts(&store), (2, 0, 3));
    }

    /// Whether every entry of a bucket file is a delete, in arrival order.
    fn deletes_of(folder: &tempfile::TempDir, name: &str) -> Vec<bool> {
        read_bucket_file::<u64>(folder.path().join(name))
            .expect("read the bucket file")
            .entries()
            .iter()
            .map(|entry| entry.is_delete())
            .collect()
    }

    #[test]
    fn a_delete_gets_the_next_sequence_number_and_goes_into_the_owning_bucket() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 2);
        // Four puts fill the first bucket, and its range is split at 30.
        for key in [10u64, 20, 30, 40] {
            store.put(key, b"value").expect("put");
        }
        assert_eq!(store.state().open.count(), 2);
        assert_eq!(*owned(&store)[1].low(), 30);

        store.delete(40).expect("delete");
        store.delete(10).expect("delete");
        assert_eq!(store.state().last_sequence, 6);
        let lower = store.state().open.bucket(0).entries().to_vec();
        assert_eq!(lower.len(), 1);
        assert_eq!((*lower[0].key(), lower[0].sequence()), (10, 6));
        assert!(lower[0].is_delete());
        let upper = store.state().open.bucket(1).entries().to_vec();
        assert_eq!(upper.len(), 1);
        assert_eq!((*upper[0].key(), upper[0].sequence()), (40, 5));
        assert!(upper[0].is_delete());

        // A put after the deletes goes on with the sequence numbers.
        store.put(10, b"again").expect("put");
        assert_eq!(store.state().open.bucket(0).entries()[1].sequence(), 7);
    }

    #[test]
    fn a_delete_fills_and_flushes_the_bucket_and_changes_no_file() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        let first = std::fs::read(folder.path().join("bucket-000001")).expect("read");

        // The delete of a key in a file goes into the open bucket.
        store.delete(1).expect("delete");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(store.get(&1).expect("get"), None);

        // A second delete fills the bucket, and it is written.
        store.delete(7).expect("delete");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert!(store.state().open.bucket(0).is_empty());
        assert_eq!(entries_of(&folder, "bucket-000002"), [(1, 3), (7, 4)]);
        assert_eq!(deletes_of(&folder, "bucket-000002"), [true, true]);
        assert_eq!(deletes_of(&folder, "bucket-000001"), [false, false]);
        // The range of the deleted keys is in the index.
        assert_eq!(store.state().buckets[1].1, range(1, 7));

        // The file with the old value is as it was.
        let after = std::fs::read(folder.path().join("bucket-000001")).expect("read");
        assert_eq!(after, first);
        assert_eq!(store.get(&1).expect("get"), None);
        assert_eq!(store.get(&2).expect("get"), Some(b"two".to_vec()));
        assert_eq!(store.get(&7).expect("get"), None);
    }

    #[test]
    fn a_deleted_key_is_gone_wherever_the_put_and_the_delete_are() {
        let folder = folder();
        let store = open_with_capacity(&folder, 3);
        let all = range(0, u64::MAX);

        // Put and delete are both in the open bucket.
        store.put(1, b"one").expect("put");
        store.delete(1).expect("delete");
        assert_eq!(files(&folder), [] as [&str; 0]);
        assert_eq!(store.get(&1).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), []);

        // Put and delete are in the same file.
        store.put(2, b"two").expect("put");
        assert_eq!(files(&folder), ["bucket-000001"]);
        assert_eq!(store.get(&1).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), [(2, b"two".to_vec())]);

        // The put is in a file, the delete in the open bucket.
        store.delete(2).expect("delete");
        assert_eq!(store.state().open.bucket(0).len(), 1);
        assert_eq!(store.get(&2).expect("get"), None);
        assert_eq!(store.scan(all).expect("scan"), []);

        // The put and the delete are in different files.
        store.put(3, b"three").expect("put");
        store.put(4, b"four").expect("put");
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert!(store.state().open.bucket(0).is_empty());
        assert_eq!(store.get(&2).expect("get"), None);
        assert_eq!(
            store.scan(all).expect("scan"),
            [(3, b"three".to_vec()), (4, b"four".to_vec())]
        );

        // The delete is in a file, a newer put in the open bucket.
        store.put(2, b"two again").expect("put");
        assert_eq!(store.get(&2).expect("get"), Some(b"two again".to_vec()));
        assert_eq!(store.scan(range(2, 2)).expect("scan").len(), 1);

        // After close and open all entries are in files.
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.get(&1).expect("get"), None);
        assert_eq!(store.get(&2).expect("get"), Some(b"two again".to_vec()));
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
        let store = open_with_capacity(&folder, 8);
        store.delete(5).expect("delete a key that was never put");
        store.put(6, b"six").expect("put");
        store.delete(6).expect("delete");
        store.delete(6).expect("delete again");
        assert_eq!(store.state().open.bucket(0).len(), 4);
        assert_eq!(store.state().last_sequence, 4);
        assert_eq!(store.get(&5).expect("get"), None);
        assert_eq!(store.get(&6).expect("get"), None);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), []);
    }

    #[test]
    fn a_bucket_of_deletes_only_is_written_on_close_and_read_after_open() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        store.delete(2).expect("delete");
        store.close().expect("close");
        assert_eq!(
            files(&folder),
            ["bucket-000001", "bucket-000002", store_list::FILE_NAME]
        );
        assert_eq!(deletes_of(&folder, "bucket-000002"), [true]);

        let store = open(&folder);
        assert_eq!(store.get(&2).expect("get"), None);
        assert_eq!(
            store.scan(range(0, u64::MAX)).expect("scan"),
            [(1, b"one".to_vec())]
        );
        // The sequence numbers go on after the delete.
        store.put(2, b"two again").expect("put");
        assert_eq!(store.state().last_sequence, 4);
        assert_eq!(store.get(&2).expect("get"), Some(b"two again".to_vec()));
    }

    #[test]
    fn a_bucket_file_is_written_under_its_real_name_and_no_temporary_name_stays() {
        let folder = folder();
        let store = open_with_capacity(&folder, 1);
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
        names.push(LOCK_FILE_NAME.to_string());
        names.sort();
        assert_eq!(all_files(&folder), names);
        fs::remove_dir(folder.path().join("bucket-000009.tmp")).expect("remove the folder");
        assert_eq!(contents(&folder), expected);
        assert_eq!(store.get(&10).expect("get"), Some(b"v10".to_vec()));
    }

    #[test]
    fn open_of_a_folder_with_leftover_temporary_files_only_gives_a_new_store() {
        // A store that crashed while it wrote its first bucket file.
        let folder = folder();
        fs::write(folder.path().join("bucket-000001.tmp"), b"half").expect("a leftover");
        let store = open_with_capacity(&folder, 1);
        assert_eq!(files(&folder), [] as [&str; 0]);
        store.put(1, b"one").expect("put");
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
    }

    #[test]
    fn open_that_fails_keeps_the_leftover_temporary_files() {
        let folder = folder();
        closed_store(&folder);
        fs::write(folder.path().join("bucket-000002.tmp"), b"half").expect("a leftover");
        fs::remove_file(folder.path().join(store_list::FILE_NAME)).expect("remove the list");
        remove_log(&folder);
        assert!(matches!(refused(&folder), Error::MissingList));
    }

    #[test]
    fn a_leftover_temporary_file_does_not_stop_the_write_of_its_bucket_file() {
        let folder = folder();
        let store = open_with_capacity(&folder, 1);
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
        let store = open_with_capacity(&folder, 1);
        assert!(store.written_since_save_point(&store.writer()).is_empty());
        store.put(40, b"forty").expect("put");
        store.put(50, b"fifty").expect("put");
        assert_eq!(
            store.written_since_save_point(&store.writer()),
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
        let store = open_with_capacity(&folder, 1);
        store.put(60, b"sixty").expect("put");
        fs::remove_file(folder.path().join("bucket-000003")).expect("remove a file");
        assert!(matches!(store.close(), Err(Error::Io(_))));
    }

    #[test]
    fn open_takes_the_lock_and_a_second_open_is_refused_at_once() {
        let folder = folder();
        let store = open(&folder);
        store.put(1, b"one").expect("put");
        let before = contents(&folder);
        let second = Store::<u64>::open(folder.path()).expect_err("the folder is open");
        assert!(matches!(second, Error::InUse));
        assert!(matches!(lock_folder(folder.path()), Err(Error::InUse)));
        assert_eq!(contents(&folder), before);
        assert_eq!(all_files(&folder), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        // The first store is as it was.
        store.put(2, b"two").expect("put");
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
    }

    #[test]
    fn close_and_drop_release_the_lock_and_keep_the_empty_lock_file() {
        let folder = folder();
        let lock_len = || {
            let lock = fs::metadata(folder.path().join(LOCK_FILE_NAME));
            lock.expect("the lock file is there").len()
        };
        let store = open(&folder);
        assert_eq!(lock_len(), 0);
        store.close().expect("close");
        assert_eq!(lock_len(), 0);

        let store = open(&folder);
        drop(store);
        assert_eq!(lock_len(), 0);

        // The lock is free: it can be taken, and is free again after that.
        drop(lock_folder(folder.path()).expect("take the lock"));
        drop(open(&folder));
        assert_eq!(lock_len(), 0);
    }

    #[test]
    fn the_lock_is_taken_before_the_folder_is_read() {
        let folder = folder();
        closed_store(&folder);
        let list = folder.path().join(store_list::FILE_NAME);
        fs::write(&list, b"not a list").expect("write a list");
        fs::write(folder.path().join("bucket-000009.tmp"), b"half").expect("a leftover");
        let before = contents(&folder);

        let lock = lock_folder(folder.path()).expect("take the lock");
        let in_use = Store::<u64>::open(folder.path()).expect_err("the folder is locked");
        assert!(matches!(in_use, Error::InUse));
        assert_eq!(contents(&folder), before);
        drop(lock);

        // Without the lock the folder is read, and the list is refused. The
        // failed open keeps no lock.
        assert!(matches!(refused(&folder), Error::StoreList(_)));
        assert!(matches!(refused(&folder), Error::StoreList(_)));
    }

    #[test]
    fn open_accepts_a_folder_with_other_files() {
        let folder = folder();
        std::fs::write(folder.path().join("notes.txt"), b"x").expect("write a file");
        let store = open(&folder);
        store.put(1, b"one").expect("put");
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
    }

    #[test]
    fn open_existing_refuses_a_missing_folder_and_creates_nothing() {
        let folder = folder();
        let missing = folder.path().join("none");
        assert!(matches!(
            Store::<u64>::open_existing(&missing),
            Err(Error::NoStore)
        ));
        assert!(!missing.exists());
    }

    #[test]
    fn open_existing_refuses_a_folder_with_no_store_and_changes_nothing() {
        let folder = folder();
        std::fs::write(folder.path().join("notes.txt"), b"not a store").expect("write a file");
        assert!(matches!(
            Store::<u64>::open_existing(folder.path()),
            Err(Error::NoStore)
        ));
        assert_eq!(all_files(&folder), ["notes.txt"]);
    }

    #[test]
    fn open_existing_opens_a_closed_store_and_a_dropped_one() {
        let folder = folder();
        let store = open(&folder);
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        let store = Store::<u64>::open_existing(folder.path()).expect("open the closed store");
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
        store.put(2, b"two").expect("put");
        drop(store);
        let store = Store::<u64>::open_existing(folder.path()).expect("open the dropped store");
        assert_eq!(store.get(&2).expect("get"), Some(b"two".to_vec()));
    }

    #[test]
    fn open_existing_takes_the_options() {
        let folder = folder();
        open(&folder).close().expect("close");
        let options = Options {
            bucket_capacity: 2,
            ..Options::default()
        };
        let store = Store::<u64>::open_existing_with(folder.path(), options).expect("open");
        store.put(1, b"a").expect("put");
        store.put(2, b"b").expect("put");
        assert_eq!(store.counts().bucket_files, 1);
        let zero = Options {
            bucket_capacity: 0,
            ..Options::default()
        };
        drop(store);
        assert!(matches!(
            Store::<u64>::open_existing_with(folder.path(), zero),
            Err(Error::ZeroBucketCapacity)
        ));
    }

    #[test]
    fn open_existing_fails_as_open_does_on_a_store_in_use_and_on_a_damaged_one() {
        let folder = folder();
        let store = open(&folder);
        assert!(matches!(
            Store::<u64>::open_existing(folder.path()),
            Err(Error::InUse)
        ));
        store.close().expect("close");
        std::fs::write(folder.path().join(store_list::FILE_NAME), b"PLISTORE").expect("damage");
        assert!(matches!(
            Store::<u64>::open_existing(folder.path()),
            Err(Error::StoreList(crate::StoreListError::Truncated))
        ));
    }

    #[test]
    fn a_folder_holds_a_store_when_it_has_a_list_a_log_or_a_bucket_file() {
        for name in [store_list::FILE_NAME, LOG_FILE_NAME, "bucket-000001"] {
            let folder = folder();
            assert!(!holds_store(folder.path()).expect("read the folder"));
            std::fs::write(folder.path().join(name), b"").expect("write a file");
            assert!(holds_store(folder.path()).expect("read the folder"));
        }
        let folder = folder();
        for name in [LOCK_FILE_NAME, "bucket-000001.tmp", "store-list.tmp"] {
            std::fs::write(folder.path().join(name), b"").expect("write a file");
        }
        assert!(!holds_store(folder.path()).expect("read the folder"));
        assert!(!holds_store(&folder.path().join("none")).expect("a missing folder"));
    }

    /// The bytes of every file in the folder, added up.
    fn bytes_in(folder: &tempfile::TempDir) -> u64 {
        all_files(folder)
            .iter()
            .map(|name| {
                std::fs::metadata(folder.path().join(name))
                    .expect("a file")
                    .len()
            })
            .sum()
    }

    #[test]
    fn the_stats_of_a_new_store() {
        let folder = folder();
        let store = open(&folder);
        let stats = store.stats().expect("stats");
        assert_eq!(
            stats,
            Stats {
                bucket_files: 0,
                bytes_on_disk: bytes_in(&folder),
                open_buckets: 1,
                entries_in_memory: 0,
                log_bytes: std::fs::metadata(folder.path().join(LOG_FILE_NAME))
                    .expect("the log")
                    .len(),
                next_sequence: 1,
            }
        );
        assert!(stats.log_bytes > 0);
        assert_eq!(stats.bytes_on_disk, stats.log_bytes);
    }

    #[test]
    fn the_stats_count_files_bytes_open_buckets_waiting_entries_the_log_and_sequences() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 16);
        let empty_log = store.stats().expect("stats").log_bytes;
        // Four entries fill the bucket: one file, and two open buckets.
        for key in 1..=4 {
            store.put(key, b"value").expect("put");
        }
        store.put(9, b"value").expect("put");
        store.delete(1).expect("delete");
        let stats = store.stats().expect("stats");
        assert_eq!(stats.bucket_files, 1);
        assert_eq!(stats.open_buckets, 2);
        assert_eq!(stats.entries_in_memory, 2);
        assert_eq!(stats.next_sequence, 7);
        assert_eq!(stats.log_bytes, log_bytes(&folder).len() as u64);
        assert!(stats.log_bytes > empty_log);
        assert_eq!(stats.bytes_on_disk, bytes_in(&folder));
        store.close().expect("close");

        // After the save point nothing waits, and the log is empty again.
        let store = open_with_buckets(&folder, 4, 16);
        let stats = store.stats().expect("stats");
        assert_eq!(stats.bucket_files, 3);
        assert_eq!(stats.open_buckets, 2);
        assert_eq!(stats.entries_in_memory, 0);
        assert_eq!(stats.next_sequence, 7);
        assert_eq!(stats.log_bytes, empty_log);
        assert_eq!(stats.bytes_on_disk, bytes_in(&folder));
    }

    #[test]
    fn a_store_can_be_sent_to_a_thread_and_shared_between_threads() {
        // This only compiles when `Store` is `Send` and `Sync`.
        fn assert_send_and_sync<T: Send + Sync>() {}
        assert_send_and_sync::<Store>();
    }

    #[test]
    fn put_and_delete_take_a_shared_store() {
        let folder = folder();
        let store = open(&folder);
        let shared: &Store = &store;
        shared.put(1, b"one").expect("put");
        shared.put(2, b"two").expect("put");
        shared.delete(1).expect("delete");
        assert_eq!(shared.get(&1).expect("get"), None);
        assert_eq!(shared.get(&2).expect("get"), Some(b"two".to_vec()));
        // `close` still takes the store itself.
        store.close().expect("close");
    }

    /// A store with a capacity of 2, up to 4 open buckets and a log limit
    /// of 103 bytes: with values of 5 bytes, every second put fills a
    /// bucket, and every fourth write is followed by a save point.
    fn open_small(folder: &tempfile::TempDir) -> Store {
        let options = Options {
            bucket_capacity: 2,
            max_open_buckets: 4,
            max_log_bytes: 103,
            ..Options::default()
        };
        Store::open_with(folder.path(), options).expect("open the store")
    }

    #[test]
    fn a_read_holds_no_lock_after_its_copy_and_gives_the_store_of_that_moment() {
        // The two steps of a `get` and of a `scan`, with writes between
        // them. The writes take both locks, on this thread, so they could
        // not return if the first step had kept one.
        let folder = folder();
        let store = open_small(&folder);
        for key in [10u64, 20, 30] {
            store.put(key, b"first").expect("put");
        }
        // The keys 10 and 20 are in a bucket file, the key 30 is in memory.
        assert_eq!(store.counts().bucket_files, 1);
        let all = range(0, u64::MAX);
        let point = range(30, 30);
        let scan = store.snapshot(&all);
        let get = store.snapshot(&point);

        // Flushes, splits of ranges and save points: every key is put
        // again or deleted, and new keys are put.
        store.delete(10).expect("delete");
        store.put(30, b"later").expect("put");
        for key in [20u64, 40, 50, 60, 5, 25, 35, 45] {
            store.put(key, b"later").expect("put");
        }
        assert!(store.state().open.count() > 1);
        assert!(store.counts().bucket_files > 4);
        assert!(folder.path().join(store_list::FILE_NAME).is_file());

        // The second step reads the files of the first, and gives the
        // store as it was then.
        let scanned = store
            .read_files(scan, &all, &store.files_read_by_scan)
            .expect("read the files");
        let scanned: Vec<(u64, Option<Vec<u8>>)> = scanned
            .into_iter()
            .map(|(key, (value, _))| (key, value))
            .collect();
        let first = Some(b"first".to_vec());
        assert_eq!(
            scanned,
            [
                (10, first.clone()),
                (20, first.clone()),
                (30, first.clone())
            ]
        );
        let mut got = store
            .read_files(get, &point, &store.files_read_by_get)
            .expect("read the files");
        assert_eq!(got.remove(&30), Some((first, 3)));
        // One file was read for the scan, and none for the key in memory.
        assert_eq!(store.counts().files_read_by_scan, 1);
        assert_eq!(store.counts().files_read_by_get, 0);

        // A read that starts now gives the store of now.
        assert_eq!(store.get(&10).expect("get"), None);
        assert_eq!(store.get(&30).expect("get"), Some(b"later".to_vec()));
        assert_eq!(store.scan(all).expect("scan").len(), 9);
    }

    #[test]
    fn a_read_goes_on_while_a_thread_holds_the_writer_lock() {
        // A write holds the writer lock while it writes to the log and to
        // bucket files. `get`, `scan` and `counts` do not take that lock.
        let folder = folder();
        let store = open_small(&folder);
        for key in [10u64, 20, 30] {
            store.put(key, b"value").expect("put");
        }
        let writer = store.writer();
        assert_eq!(store.get(&10).expect("get"), Some(b"value".to_vec()));
        assert_eq!(store.get(&30).expect("get"), Some(b"value".to_vec()));
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 3);
        assert_eq!(store.counts().bucket_files, 1);
        drop(writer);
    }

    #[test]
    fn readers_see_whole_writes_in_order_through_flushes_and_save_points() {
        // The write `n` puts the key `n % 8` with the value `n`. So after
        // the first `m` writes the key `k` holds the highest `n` below `m`
        // with `n % 8 == k`, and a scan of that moment gives `m` back: its
        // highest value is `m - 1`, and every other key holds the last
        // write before that one.
        const WRITES: u64 = 400;
        const KEYS: u64 = 8;
        let folder = folder();
        let store = open_small(&folder);
        let done = std::sync::atomic::AtomicBool::new(false);
        let all = range(0, u64::MAX);
        let value_of = |bytes: &[u8]| -> u64 {
            let text = std::str::from_utf8(bytes).expect("a number");
            text.parse().expect("a number")
        };
        // The number of writes a scan result is the store after.
        let writes_in = |scanned: &[(u64, Vec<u8>)]| -> u64 {
            let values = scanned.iter().map(|(_, value)| value_of(value));
            let writes = values.max().map_or(0, |highest| highest + 1);
            let expected: Vec<(u64, Vec<u8>)> = (0..KEYS)
                .filter_map(|key| {
                    let last = (0..writes).rev().find(|n| n % KEYS == key)?;
                    Some((key, format!("{last:05}").into_bytes()))
                })
                .collect();
            assert_eq!(scanned, expected, "not the store after {writes} writes");
            writes
        };
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    let mut seen = 0;
                    let mut finished = false;
                    while !finished {
                        // Read before the scan: the scan after the last
                        // write is then checked too.
                        finished = done.load(Ordering::SeqCst);
                        let writes = writes_in(&store.scan(all).expect("scan"));
                        assert!(writes >= seen, "{writes} writes after {seen}");
                        seen = writes;
                        // A key never goes back to an older value.
                        let got = store.get(&(seen % KEYS)).expect("get");
                        let got = got.map_or(0, |value| value_of(&value) + 1);
                        assert!(got + KEYS > seen, "the value {got} after {seen} writes");
                        store.counts();
                    }
                    assert_eq!(seen, WRITES);
                });
            }
            for n in 0..WRITES {
                let value = format!("{n:05}");
                store.put(n % KEYS, value.as_bytes()).expect("put");
            }
            done.store(true, Ordering::SeqCst);
        });
        // Flushes, splits and save points happened while the readers read.
        assert!(store.counts().bucket_files >= WRITES / 2);
        assert!(store.state().open.count() > 1);
        assert_eq!(log_bytes(&folder).len(), EMPTY_LOG_LEN);
    }

    /// Starts a put of the key 0 and holds it in the middle of its write to
    /// the log. Then starts a put of each of `keys` in a thread of its own,
    /// each when the one before is in the line, so they wait there in this
    /// order. Returns what lets the held put go on, and the threads, the
    /// one of the held put first.
    ///
    /// Nothing here depends on timing: the held put waits for the test,
    /// and the test waits until it sees each write in the line.
    fn held_put_and_line<'scope>(
        scope: &'scope thread::Scope<'scope, '_>,
        store: &'scope Store,
        keys: &[u64],
    ) -> (
        std::sync::mpsc::Sender<()>,
        Vec<thread::ScopedJoinHandle<'scope, Result<(), Error>>>,
    ) {
        let (there, is_there) = std::sync::mpsc::channel();
        let (go_on, may_go_on) = std::sync::mpsc::channel();
        store.writer().hold_next_log_write = Some((there, may_go_on));
        let mut threads = vec![scope.spawn(move || store.put(0, b"held"))];
        is_there.recv().expect("the put reaches its log write");
        for (before, &key) in keys.iter().enumerate() {
            threads.push(scope.spawn(move || store.put(key, &key.to_le_bytes())));
            while store.line().waiting.len() <= before {
                thread::yield_now();
            }
        }
        (go_on, threads)
    }

    /// Holds a put of the key 0 in its log write, lines puts of `keys` up
    /// behind it, lets go, and returns the results of the puts of `keys`.
    /// The held put must work.
    fn results_of_a_held_put_and_line(store: &Store, keys: &[u64]) -> Vec<Result<(), Error>> {
        thread::scope(|scope| {
            let (go_on, threads) = held_put_and_line(scope, store, keys);
            go_on.send(()).expect("the held put waits");
            let mut results = threads
                .into_iter()
                .map(|thread| thread.join().expect("no put panics"));
            results.next().expect("the held put").expect("the held put");
            results.collect()
        })
    }

    /// The record of a put that `held_put_and_line` lined up.
    fn lined_up(key: u64, sequence: u64) -> LogRecord {
        put_record(key, sequence, &key.to_le_bytes())
    }

    #[test]
    fn writes_that_wait_while_another_is_added_to_the_log_go_into_the_log_as_one_write() {
        for sync_writes in [false, true] {
            let folder = folder();
            let options = Options {
                sync_writes,
                ..Options::default()
            };
            let store = Store::open_with(folder.path(), options).expect("open the store");
            thread::scope(|scope| {
                let (go_on, threads) = held_put_and_line(scope, &store, &[1, 2, 3, 4, 5]);
                // The first put is in the middle of its log write, and the
                // five others wait in line: nothing is written yet.
                assert_eq!(store.line().waiting.len(), 5);
                assert_eq!(store.counts().log_written_to, 0);
                assert_eq!(store.counts().log_forced_to_disk, 0);
                assert_eq!(logged(&folder), []);
                // Readers are not held up by the writers in line.
                assert_eq!(store.get(&0).expect("get"), None);
                assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), []);
                go_on.send(()).expect("the held put waits");
                for thread in threads {
                    thread.join().expect("no put panics").expect("put");
                }
            });
            // One write to the log for the put that was held, and one for
            // the five that waited: and as many forcings with the option.
            let counts = store.counts();
            assert_eq!(counts.log_written_to, 2, "sync_writes: {sync_writes}");
            let forced = if sync_writes { 2 } else { 0 };
            assert_eq!(counts.log_forced_to_disk, forced);
            // The sequence numbers follow the order in the line.
            let records = [
                put_record(0, 1, b"held"),
                lined_up(1, 2),
                lined_up(2, 3),
                lined_up(3, 4),
                lined_up(4, 5),
                lined_up(5, 6),
            ];
            assert_eq!(logged(&folder), records);
            assert_eq!(store.state().last_sequence, 6);
            let sequences: Vec<u64> = store
                .state()
                .open
                .bucket(0)
                .entries()
                .iter()
                .map(|entry| entry.sequence())
                .collect();
            assert_eq!(sequences, [1, 2, 3, 4, 5, 6]);
            assert!(store.line().waiting.is_empty());
            assert!(store.line().done.is_empty());
            let held = store.scan(range(0, u64::MAX)).expect("scan");
            assert_eq!(held.len(), 6);
            drop(store);
            let store = Store::open_with(folder.path(), options).expect("open again");
            assert_eq!(store.counts().log_records_applied, 6);
            assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), held);
        }
    }

    #[test]
    fn with_one_thread_every_write_is_one_write_to_the_log() {
        for sync_writes in [false, true] {
            let folder = folder();
            let options = Options {
                bucket_capacity: 3,
                max_log_bytes: 200,
                sync_writes,
                ..Options::default()
            };
            let store = Store::open_with(folder.path(), options).expect("open the store");
            assert_eq!(store.counts().log_written_to, 0);
            for key in 0..20u64 {
                store.put(key, b"value").expect("put");
                store.delete(key / 2).expect("delete");
                assert_eq!(store.counts().log_written_to, 2 * (key + 1));
            }
            let forced = if sync_writes { 40 } else { 0 };
            assert_eq!(store.counts().log_forced_to_disk, forced);
            // A write that cannot be logged is not counted.
            store.writer().fail_next_log_write = true;
            assert!(matches!(store.put(1, b"one"), Err(Error::Io(_))));
            assert_eq!(store.counts().log_written_to, 40);
            drop(store);
            // The count starts again when the store is opened.
            let store = Store::<u64>::open_with(folder.path(), options).expect("open again");
            assert_eq!(store.counts().log_written_to, 0);
        }
    }

    #[test]
    fn a_group_holds_no_more_writes_for_a_bucket_than_the_bucket_has_room_for() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 1);
        let results = results_of_a_held_put_and_line(&store, &[1, 2, 3, 4]);
        assert!(results.iter().all(|result| result.is_ok()), "{results:?}");
        // The held put left room for one entry, so the put of the key 1
        // goes into the log alone and fills the bucket, which is written.
        // The puts of the keys 2 and 3 fill the next bucket, and the put of
        // the key 4 follows them.
        assert_eq!(store.counts().log_written_to, 4);
        assert_eq!(files(&folder), ["bucket-000001", "bucket-000002"]);
        assert_eq!(entries_of(&folder, "bucket-000001"), [(0, 1), (1, 2)]);
        assert_eq!(entries_of(&folder, "bucket-000002"), [(2, 3), (3, 4)]);
        assert_eq!(logged(&folder).len(), 5);
        assert_eq!(logged(&folder)[4], lined_up(4, 5));
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 5);
    }

    #[test]
    fn a_write_of_a_group_that_cannot_be_logged_returns_its_error_to_its_own_caller() {
        let folder = folder();
        let store = open(&folder);
        store.writer().fail_log_writes_with_key = Some(3);
        let results = results_of_a_held_put_and_line(&store, &[1, 2, 3, 4]);
        // Only the put of the key 3 failed. The others are in the log and
        // in the store, in their order, and no sequence number is missing.
        assert!(matches!(
            results[..],
            [Ok(()), Ok(()), Err(Error::Io(_)), Ok(())]
        ));
        assert_eq!(
            logged(&folder),
            [
                put_record(0, 1, b"held"),
                lined_up(1, 2),
                lined_up(2, 3),
                lined_up(4, 4),
            ]
        );
        assert_eq!(store.state().last_sequence, 4);
        assert_eq!(store.get(&3).expect("get"), None);
        assert_eq!(
            store.get(&4).expect("get"),
            Some(4u64.to_le_bytes().to_vec())
        );
        // The write of the four together failed, and then three of them
        // were written alone.
        assert_eq!(store.counts().log_written_to, 4);
    }

    #[test]
    fn when_the_forcing_of_a_group_fails_every_write_of_the_group_returns_the_error() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 1000);
        store.writer().fail_log_syncs_with_key = Some(2);
        let results = results_of_a_held_put_and_line(&store, &[1, 2, 3]);
        assert!(matches!(
            results[..],
            [Err(Error::Io(_)), Err(Error::Io(_)), Err(Error::Io(_))]
        ));
        // Only the forcing for the held put is counted. The records are in
        // the log, so the entries are in the store.
        assert_eq!(store.counts().log_forced_to_disk, 1);
        assert_eq!(store.counts().log_written_to, 2);
        assert_eq!(logged(&folder).len(), 4);
        assert_eq!(store.scan(range(0, u64::MAX)).expect("scan").len(), 4);
        // No write is taken after that, alone or in a group.
        store.writer().fail_log_syncs_with_key = None;
        assert!(matches!(store.put(9, b"nine"), Err(Error::LogNotForced)));
        assert_eq!(logged(&folder).len(), 4);
    }

    #[test]
    fn after_a_forcing_that_failed_a_group_is_refused_write_by_write() {
        let folder = folder();
        let store = open_with_sync_writes(&folder, 1000);
        // The forcing for the held put fails, and the puts in line behind
        // it are refused.
        store.writer().fail_log_syncs_with_key = Some(0);
        thread::scope(|scope| {
            let (go_on, threads) = held_put_and_line(scope, &store, &[1, 2]);
            go_on.send(()).expect("the held put waits");
            let results: Vec<Result<(), Error>> = threads
                .into_iter()
                .map(|thread| thread.join().expect("no put panics"))
                .collect();
            assert!(matches!(
                results[..],
                [
                    Err(Error::Io(_)),
                    Err(Error::LogNotForced),
                    Err(Error::LogNotForced)
                ]
            ));
        });
        assert_eq!(logged(&folder), [put_record(0, 1, b"held")]);
        assert_eq!(store.state().last_sequence, 1);
    }

    #[test]
    fn when_the_thread_that_writes_a_group_panics_the_writes_in_line_panic_too() {
        let folder = folder();
        let store = open(&folder);
        thread::scope(|scope| {
            let (go_on, threads) = held_put_and_line(scope, &store, &[1, 2]);
            // The held put panics: nothing lets it go on any more.
            drop(go_on);
            for thread in threads {
                assert!(thread.join().is_err());
            }
            // And so does every later write. None of them waits for ever.
            assert!(scope.spawn(|| store.put(3, b"three")).join().is_err());
        });
    }

    #[test]
    fn a_put_made_while_its_thread_unwinds_from_another_panic_works() {
        /// Puts to the store when it is dropped.
        struct PutsWhenDropped<'a>(&'a Store);

        impl Drop for PutsWhenDropped<'_> {
            fn drop(&mut self) {
                self.0.put(1, b"one").expect("put while unwinding");
                self.0.delete(2).expect("delete while unwinding");
            }
        }

        let folder = folder();
        let store = open(&folder);
        store.put(2, b"two").expect("put");
        thread::scope(|scope| {
            let thread = scope.spawn(|| {
                let _puts = PutsWhenDropped(&store);
                panic!("a panic that has nothing to do with the store");
            });
            assert!(thread.join().is_err());
        });
        // The writes worked, and the panic was not one inside a write: the
        // store goes on.
        assert_eq!(store.get(&1).expect("get"), Some(b"one".to_vec()));
        assert_eq!(store.get(&2).expect("get"), None);
        store.put(3, b"three").expect("put after the panic");
        assert_eq!(store.get(&3).expect("get"), Some(b"three".to_vec()));
    }

    /// The options of the stores of the tests of key types: a bucket file
    /// after every four entries, and up to four open buckets.
    fn small_options() -> Options {
        Options {
            bucket_capacity: 4,
            max_open_buckets: 4,
            ..Options::default()
        }
    }

    /// The value the tests of key types put under the key at `position`.
    fn value_at(position: usize, round: u32) -> Vec<u8> {
        format!("value {position} of round {round}").into_bytes()
    }

    /// Fails unless `get` of every key of `keys` and a scan of all of them,
    /// and of a part of them, give what `expected` holds.
    fn assert_holds<K: Key>(store: &Store<K>, keys: &[K], expected: &BTreeMap<K, Vec<u8>>) {
        for key in keys {
            assert_eq!(
                store.get(key).expect("get"),
                expected.get(key).cloned(),
                "{key:?}"
            );
        }
        let all: Vec<(K, Vec<u8>)> = expected.clone().into_iter().collect();
        let (lowest, highest) = (keys[0].clone(), keys[keys.len() - 1].clone());
        let everything = Interval::new(lowest, highest).expect("the keys are sorted");
        assert_eq!(store.scan(everything).expect("scan"), all);
        let (low, high) = (&keys[keys.len() / 4], &keys[keys.len() / 2]);
        let part: Vec<(K, Vec<u8>)> = all
            .iter()
            .filter(|(key, _)| low <= key && key <= high)
            .cloned()
            .collect();
        let range = Interval::new(low.clone(), high.clone()).expect("the keys are sorted");
        assert_eq!(store.scan(range).expect("scan"), part);
    }

    /// Fails unless every function that opens a store refuses the folder,
    /// which holds a store of `K` keys, as a store of `O` keys, with the
    /// error that holds both key types, and changes nothing in the folder.
    fn assert_refused_as<K: Key, O: Key>(folder: &tempfile::TempDir) {
        let before = contents(folder);
        let path = folder.path();
        let opened = [
            Store::<O>::open(path),
            Store::<O>::open_with(path, small_options()),
            Store::<O>::open_existing(path),
            Store::<O>::open_existing_with(path, small_options()),
        ];
        for opened in opened {
            let error = opened.expect_err("a store of another key type must not open");
            assert!(
                matches!(
                    error,
                    Error::WrongKeyType { store, opened }
                        if store == K::TYPE && opened == O::TYPE
                ),
                "{error:?}"
            );
            assert_eq!(
                error.to_string(),
                format!(
                    "the store holds keys of the type {}, and it was opened as a store of \
                     keys of the type {}",
                    K::TYPE.name(),
                    O::TYPE.name()
                )
            );
            assert_eq!(contents(folder), before, "the open changed the folder");
        }
    }

    /// A store of `K` keys does what a store does: `keys` are at least 24
    /// keys, sorted, each once.
    fn a_store_of_keys_of_one_type<K: Key, O: Key>(keys: &[K]) {
        assert!(keys.len() >= 24 && keys.windows(2).all(|pair| pair[0] < pair[1]));
        // The order of the puts takes every seventh key.
        assert_ne!(
            keys.len() % 7,
            0,
            "7 must share no factor with the number of keys"
        );
        let folder = folder();
        let store = Store::<K>::open_with(folder.path(), small_options()).expect("open");
        let mut expected = BTreeMap::new();
        for key in keys {
            assert_eq!(store.get(key).expect("get"), None);
        }
        // Every key is put, in an order that is not sorted.
        for step in 0..keys.len() {
            let position = (step * 7 + 3) % keys.len();
            store
                .put(keys[position].clone(), &value_at(position, 1))
                .expect("put");
            expected.insert(keys[position].clone(), value_at(position, 1));
        }
        assert_holds(&store, keys, &expected);
        // Every second key is put again, and every third is deleted.
        for position in (0..keys.len()).step_by(2) {
            store
                .put(keys[position].clone(), &value_at(position, 2))
                .expect("put again");
            expected.insert(keys[position].clone(), value_at(position, 2));
        }
        for position in (0..keys.len()).step_by(3) {
            store.delete(keys[position].clone()).expect("delete");
            expected.remove(&keys[position]);
        }
        // A key that is deleted already, and one that is put after it.
        store.delete(keys[0].clone()).expect("delete again");
        store
            .put(keys[3].clone(), &value_at(3, 3))
            .expect("put after a delete");
        expected.insert(keys[3].clone(), value_at(3, 3));
        assert_holds(&store, keys, &expected);

        // Full buckets were written, and the range of an open bucket was
        // split. The bucket files and the log hold keys of the type `K`.
        assert!(store.counts().bucket_files > 4);
        assert_eq!(store.stats().expect("stats").open_buckets, 4);
        let first = read_bucket_file::<K>(folder.path().join("bucket-000001"))
            .expect("a bucket file of the key type of the store");
        assert_eq!(first.len(), 4);
        assert_eq!(
            read_bucket_file_key_type(folder.path().join("bucket-000001")).expect("the key type"),
            K::TYPE
        );
        assert_eq!(log_bytes(&folder)[12], K::TYPE.tag());

        // Dropped without a close, and opened again from the log.
        let writes = store.stats().expect("stats").next_sequence - 1;
        drop(store);
        assert!(!folder.path().join(store_list::FILE_NAME).exists());
        let logged = read_log::<K>(folder.path().join(LOG_FILE_NAME)).expect("read the log");
        assert_eq!(logged.records.len() as u64, writes);
        let store = Store::<K>::open_with(folder.path(), small_options()).expect("open again");
        assert_eq!(store.counts().log_records_applied, writes);
        assert_eq!(store.stats().expect("stats").next_sequence, writes + 1);
        assert_holds(&store, keys, &expected);

        // Closed, and opened again from the list, which names the key type.
        store.close().expect("close");
        let list = fs::read(folder.path().join(store_list::FILE_NAME)).expect("read the list");
        assert_eq!(list[12], K::TYPE.tag());
        let store = Store::<K>::open_with(folder.path(), small_options()).expect("open again");
        assert_eq!(store.counts().log_records_applied, 0);
        assert_eq!(store.stats().expect("stats").open_buckets, 4);
        assert_holds(&store, keys, &expected);
        store.put(keys[0].clone(), b"after the close").expect("put");
        expected.insert(keys[0].clone(), b"after the close".to_vec());
        store.close().expect("close");

        // A store with a list is refused with another key type.
        assert_refused_as::<K, O>(&folder);
        let store = Store::<K>::open_existing(folder.path()).expect("open with its key type");
        assert_holds(&store, keys, &expected);
        drop(store);

        // And so is a store that has only a log.
        let only_log = tempfile::tempdir().expect("a temporary folder");
        let store = Store::<K>::open(only_log.path()).expect("open");
        store.put(keys[1].clone(), b"in the log").expect("put");
        store.delete(keys[2].clone()).expect("delete");
        drop(store);
        assert_eq!(all_files(&only_log), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        assert_refused_as::<K, O>(&only_log);
        let store = Store::<K>::open_existing(only_log.path()).expect("open with its key type");
        assert_eq!(store.counts().log_records_applied, 2);
        assert_eq!(
            store.get(&keys[1]).expect("get"),
            Some(b"in the log".to_vec())
        );
        assert_eq!(store.get(&keys[2]).expect("get"), None);
    }

    /// 31 whole numbers with a sign, sorted: the lowest and the highest
    /// there are, negative ones, 0 and positive ones.
    fn i64_keys() -> Vec<i64> {
        let mut keys: Vec<i64> = (-14..=14).map(|number| number * 1_000_003).collect();
        keys.insert(0, i64::MIN);
        keys.push(i64::MAX);
        keys
    }

    /// 31 floating-point numbers, sorted: both infinities, negative
    /// numbers, 0 and positive ones, with fractions.
    fn float_keys() -> Vec<FloatKey> {
        let mut numbers: Vec<f64> = (-14..=14).map(|number| f64::from(number) * 0.75).collect();
        numbers.insert(0, f64::NEG_INFINITY);
        numbers.push(f64::INFINITY);
        numbers
            .into_iter()
            .map(|number| FloatKey::new(number).expect("a number"))
            .collect()
    }

    /// 31 texts, sorted by their bytes: the empty text first, then texts of
    /// several lengths, with letters outside ASCII among them.
    fn text_keys() -> Vec<String> {
        let mut keys = vec![String::new()];
        for first in ["a", "b", "key ", "z", "é", "日本"] {
            for rest in ["", "0", "00", "1", "é"] {
                keys.push(format!("{first}{rest}"));
            }
        }
        keys
    }

    #[test]
    fn a_store_of_i64_keys_does_what_a_store_of_u64_keys_does() {
        a_store_of_keys_of_one_type::<i64, u64>(&i64_keys());
        a_store_of_keys_of_one_type::<i64, FloatKey>(&i64_keys());
    }

    #[test]
    fn a_store_of_float_keys_does_what_a_store_of_u64_keys_does() {
        a_store_of_keys_of_one_type::<FloatKey, u64>(&float_keys());
        a_store_of_keys_of_one_type::<FloatKey, String>(&float_keys());
    }

    #[test]
    fn a_store_of_text_keys_does_what_a_store_of_u64_keys_does() {
        a_store_of_keys_of_one_type::<String, u64>(&text_keys());
        a_store_of_keys_of_one_type::<String, i64>(&text_keys());
    }

    #[test]
    fn a_store_of_u64_keys_is_refused_with_another_key_type() {
        // With a list, and a log that was started again.
        let closed = folder();
        closed_store(&closed);
        assert_refused_as::<u64, String>(&closed);
        assert_refused_as::<u64, i64>(&closed);
        // With a list, and a log that holds records.
        let dropped = folder();
        dropped_store(&dropped);
        assert_refused_as::<u64, FloatKey>(&dropped);
        // With only a log.
        let only_log = folder();
        let store = open(&only_log);
        store.put(1, b"one").expect("put");
        drop(store);
        assert_eq!(all_files(&only_log), [LOCK_FILE_NAME, LOG_FILE_NAME]);
        assert_refused_as::<u64, String>(&only_log);
        assert_eq!(open(&only_log).get(&1).expect("get"), Some(b"one".to_vec()));
    }

    #[test]
    fn a_store_that_names_no_key_type_is_one_of_u64_keys() {
        let folder = folder();
        let store: Store = Store::open(folder.path()).expect("open");
        let key: u64 = 7;
        store.put(key, b"seven").expect("put");
        store.close().expect("close");
        let list = fs::read(folder.path().join(store_list::FILE_NAME)).expect("read the list");
        assert_eq!(list[12], KeyType::U64.tag());
        let store = Store::<u64>::open(folder.path()).expect("open as a store of u64 keys");
        assert_eq!(store.get(&key).expect("get"), Some(b"seven".to_vec()));
    }

    #[test]
    fn a_list_and_a_log_of_two_key_types_are_not_a_store_of_another_key_type() {
        // The list of a store of text keys beside the log of a store of
        // `u64` keys: each file is refused as itself, whichever key type
        // the folder is opened with.
        let texts = folder();
        let store = Store::<String>::open(texts.path()).expect("open");
        store.put("a".to_string(), b"value").expect("put");
        store.close().expect("close");
        let numbers = folder();
        closed_store(&numbers);
        fs::copy(
            numbers.path().join(LOG_FILE_NAME),
            texts.path().join(LOG_FILE_NAME),
        )
        .expect("copy the log");
        let before = contents(&texts);
        assert!(matches!(
            Store::<u64>::open(texts.path()),
            Err(Error::StoreList(StoreListError::WrongKeyType {
                file: KeyType::Text,
                expected: KeyType::U64,
            }))
        ));
        assert!(matches!(
            Store::<String>::open(texts.path()),
            Err(Error::Log(LogError::WrongKeyType {
                file: KeyType::U64,
                expected: KeyType::Text,
            }))
        ));
        assert!(matches!(
            Store::<i64>::open(texts.path()),
            Err(Error::StoreList(StoreListError::WrongKeyType {
                file: KeyType::Text,
                expected: KeyType::I64,
            }))
        ));
        assert_eq!(contents(&texts), before);
    }

    /// Keys of one number type for the tests of `nearest`: the key for a
    /// small whole number, in the order of the numbers and with distances
    /// in proportion to theirs, and the lowest and the highest key of the
    /// type.
    struct NumberKeys<K> {
        at: fn(i64) -> K,
        lowest: K,
        highest: K,
    }

    fn u64_numbers() -> NumberKeys<u64> {
        NumberKeys {
            at: |number| (1_000 + number) as u64,
            lowest: 0,
            highest: u64::MAX,
        }
    }

    fn i64_numbers() -> NumberKeys<i64> {
        NumberKeys {
            at: |number| number,
            lowest: i64::MIN,
            highest: i64::MAX,
        }
    }

    fn float_numbers() -> NumberKeys<FloatKey> {
        NumberKeys {
            at: |number| FloatKey::new(number as f64 * 0.5).expect("a number"),
            lowest: FloatKey::new(f64::NEG_INFINITY).expect("a number"),
            highest: FloatKey::new(f64::INFINITY).expect("a number"),
        }
    }

    /// A store of any key type with one open bucket, which is never split.
    fn open_keys<K: Key>(folder: &tempfile::TempDir, bucket_capacity: usize) -> Store<K> {
        let options = Options {
            bucket_capacity,
            max_open_buckets: 1,
            ..Options::default()
        };
        Store::open_with(folder.path(), options).expect("open the store")
    }

    /// Puts the key of each number with the text as its value, and deletes
    /// the key of a number that comes with no text, in this order.
    fn write_numbers<K: NumberKey>(
        store: &Store<K>,
        keys: &NumberKeys<K>,
        writes: &[(i64, Option<&str>)],
    ) {
        for &(number, value) in writes {
            match value {
                Some(value) => store.put((keys.at)(number), value.as_bytes()).expect("put"),
                None => store.delete((keys.at)(number)).expect("delete"),
            }
        }
    }

    /// The answer of `nearest` with the keys of these numbers and these
    /// values, in this order.
    fn answer<K: NumberKey>(keys: &NumberKeys<K>, pairs: &[(i64, &str)]) -> Vec<(K, Vec<u8>)> {
        pairs
            .iter()
            .map(|&(number, value)| ((keys.at)(number), value.as_bytes().to_vec()))
            .collect()
    }

    /// The `k` keys of `held` nearest to `key`, worked out directly: every
    /// key with its distance, sorted by the distance and then by the key.
    fn nearest_of<K: NumberKey>(
        held: &BTreeMap<K, Vec<u8>>,
        key: &K,
        k: usize,
    ) -> Vec<(K, Vec<u8>)> {
        let mut all: Vec<(K::Distance, &K, &Vec<u8>)> = held
            .iter()
            .map(|(held, value)| (key.distance(held), held, value))
            .collect();
        all.sort_by(|one, other| (&one.0, one.1).cmp(&(&other.0, other.1)));
        all.into_iter()
            .take(k)
            .map(|(_, key, value)| (key.clone(), value.clone()))
            .collect()
    }

    fn nearest_in_an_empty_store_is_empty<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        for key in [(keys.at)(0), keys.lowest, keys.highest] {
            assert_eq!(store.nearest(&key, 3).expect("nearest"), []);
        }
        assert_eq!(store.counts().files_read_by_nearest, 0);
    }

    #[test]
    fn nearest_in_an_empty_store_gives_an_empty_answer() {
        nearest_in_an_empty_store_is_empty(u64_numbers());
        nearest_in_an_empty_store_is_empty(i64_numbers());
        nearest_in_an_empty_store_is_empty(float_numbers());
    }

    fn nearest_with_k_of_0_is_empty<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        // The keys of -1 and 0 are in a bucket file, the key of 1 is in
        // the open bucket.
        write_numbers(
            &store,
            &keys,
            &[(-1, Some("a")), (0, Some("b")), (1, Some("c"))],
        );
        assert_eq!(store.counts().bucket_files, 1);
        assert_eq!(store.nearest(&(keys.at)(0), 0).expect("nearest"), []);
        // Nothing is read for it.
        assert_eq!(store.counts().files_read_by_nearest, 0);
    }

    #[test]
    fn nearest_with_k_of_0_gives_an_empty_answer_and_reads_no_file() {
        nearest_with_k_of_0_is_empty(u64_numbers());
        nearest_with_k_of_0_is_empty(i64_numbers());
        nearest_with_k_of_0_is_empty(float_numbers());
    }

    fn nearest_with_fewer_keys_than_k_gives_all<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        write_numbers(
            &store,
            &keys,
            &[(-3, Some("a")), (7, Some("b")), (1, Some("c"))],
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), 10).expect("nearest"),
            answer(&keys, &[(1, "c"), (-3, "a"), (7, "b")])
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), 3).expect("nearest"),
            answer(&keys, &[(1, "c"), (-3, "a"), (7, "b")])
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), usize::MAX).expect("nearest"),
            answer(&keys, &[(1, "c"), (-3, "a"), (7, "b")])
        );
    }

    #[test]
    fn nearest_in_a_store_with_fewer_keys_than_k_gives_all_of_them() {
        nearest_with_fewer_keys_than_k_gives_all(u64_numbers());
        nearest_with_fewer_keys_than_k_gives_all(i64_numbers());
        nearest_with_fewer_keys_than_k_gives_all(float_numbers());
    }

    fn nearest_gives_the_key_itself_first<K: NumberKey>(keys: NumberKeys<K>) {
        for capacity in [2, 100] {
            let folder = folder();
            let store = open_keys::<K>(&folder, capacity);
            write_numbers(
                &store,
                &keys,
                &[
                    (5, Some("a")),
                    (-2, Some("b")),
                    (0, Some("c")),
                    (3, Some("d")),
                ],
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 1).expect("nearest"),
                answer(&keys, &[(0, "c")])
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 3).expect("nearest"),
                answer(&keys, &[(0, "c"), (-2, "b"), (3, "d")])
            );
        }
    }

    #[test]
    fn nearest_gives_the_key_itself_first_when_it_is_in_the_store() {
        nearest_gives_the_key_itself_first(u64_numbers());
        nearest_gives_the_key_itself_first(i64_numbers());
        nearest_gives_the_key_itself_first(float_numbers());
    }

    fn nearest_gives_the_lower_of_two_keys_first<K: NumberKey>(keys: NumberKeys<K>) {
        // With a capacity of 2 the keys are in two bucket files, with 3 in
        // a file and in the open bucket, with 100 in the open bucket.
        for capacity in [2, 3, 100] {
            let folder = folder();
            let store = open_keys::<K>(&folder, capacity);
            // The higher key of each pair is put first.
            write_numbers(
                &store,
                &keys,
                &[
                    (2, Some("a")),
                    (-4, Some("b")),
                    (4, Some("c")),
                    (-2, Some("d")),
                ],
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 1).expect("nearest"),
                answer(&keys, &[(-2, "d")]),
                "capacity {capacity}"
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 2).expect("nearest"),
                answer(&keys, &[(-2, "d"), (2, "a")])
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 3).expect("nearest"),
                answer(&keys, &[(-2, "d"), (2, "a"), (-4, "b")])
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 4).expect("nearest"),
                answer(&keys, &[(-2, "d"), (2, "a"), (-4, "b"), (4, "c")])
            );
        }
    }

    #[test]
    fn nearest_gives_the_lower_key_first_of_two_at_the_same_distance() {
        nearest_gives_the_lower_of_two_keys_first(u64_numbers());
        nearest_gives_the_lower_of_two_keys_first(i64_numbers());
        nearest_gives_the_lower_of_two_keys_first(float_numbers());
    }

    fn nearest_finds_keys_wherever_they_are<K: NumberKey>(keys: NumberKeys<K>) {
        // Four keys, and then two of them again. With a capacity of 100
        // all six entries are in the open bucket; with 2 they are in three
        // bucket files; with 4 the first four are in a bucket file and the
        // two newer ones in the open bucket.
        for (capacity, bucket_files, entries_in_memory) in [(100, 0, 6), (2, 3, 0), (4, 1, 2)] {
            let folder = folder();
            let store = open_keys::<K>(&folder, capacity);
            write_numbers(
                &store,
                &keys,
                &[
                    (-4, Some("a")),
                    (-1, Some("b")),
                    (3, Some("c")),
                    (6, Some("d")),
                    (-1, Some("b again")),
                    (6, Some("d again")),
                ],
            );
            let stats = store.stats().expect("stats");
            assert_eq!(stats.bucket_files, bucket_files);
            assert_eq!(stats.entries_in_memory, entries_in_memory);
            assert_eq!(
                store.nearest(&(keys.at)(0), 1).expect("nearest"),
                answer(&keys, &[(-1, "b again")]),
                "capacity {capacity}"
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 3).expect("nearest"),
                answer(&keys, &[(-1, "b again"), (3, "c"), (-4, "a")]),
                "capacity {capacity}"
            );
            assert_eq!(
                store.nearest(&(keys.at)(0), 4).expect("nearest"),
                answer(
                    &keys,
                    &[(-1, "b again"), (3, "c"), (-4, "a"), (6, "d again")]
                ),
                "capacity {capacity}"
            );
        }
    }

    #[test]
    fn nearest_finds_keys_in_the_open_buckets_in_bucket_files_and_in_both() {
        nearest_finds_keys_wherever_they_are(u64_numbers());
        nearest_finds_keys_wherever_they_are(i64_numbers());
        nearest_finds_keys_wherever_they_are(float_numbers());
    }

    fn nearest_leaves_out_a_deleted_key<K: NumberKey>(keys: NumberKeys<K>) {
        // The put of the key of 1 is in the first bucket file, which holds
        // the keys of -5 and 1, so the key of 0 is inside its range: its
        // distance is the lowest there is. The delete is further away:
        // first in the open bucket, and after one more put in the second
        // bucket file, which holds the keys of 1 and 9.
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        write_numbers(&store, &keys, &[(-5, Some("a")), (1, Some("b")), (1, None)]);
        assert_eq!(store.stats().expect("stats").entries_in_memory, 1);
        assert_eq!(
            store.nearest(&(keys.at)(0), 1).expect("nearest"),
            answer(&keys, &[(-5, "a")])
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), 2).expect("nearest"),
            answer(&keys, &[(-5, "a")])
        );

        write_numbers(&store, &keys, &[(9, Some("c"))]);
        let stats = store.stats().expect("stats");
        assert_eq!((stats.bucket_files, stats.entries_in_memory), (2, 0));
        assert_eq!(
            store.nearest(&(keys.at)(0), 1).expect("nearest"),
            answer(&keys, &[(-5, "a")])
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), 2).expect("nearest"),
            answer(&keys, &[(-5, "a"), (9, "c")])
        );
        // The deleted key itself is searched.
        assert_eq!(
            store.nearest(&(keys.at)(1), 1).expect("nearest"),
            answer(&keys, &[(-5, "a")])
        );
    }

    #[test]
    fn nearest_never_gives_a_deleted_key_whose_put_is_in_a_nearer_bucket_file() {
        nearest_leaves_out_a_deleted_key(u64_numbers());
        nearest_leaves_out_a_deleted_key(i64_numbers());
        nearest_leaves_out_a_deleted_key(float_numbers());
    }

    fn nearest_gives_a_key_put_again_after_a_delete<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        // The first put is in the first bucket file, the delete in the
        // second, and the put after it in the open bucket.
        write_numbers(
            &store,
            &keys,
            &[
                (1, Some("old")),
                (4, Some("a")),
                (1, None),
                (8, Some("b")),
                (1, Some("new")),
            ],
        );
        let stats = store.stats().expect("stats");
        assert_eq!((stats.bucket_files, stats.entries_in_memory), (2, 1));
        assert_eq!(
            store.nearest(&(keys.at)(0), 2).expect("nearest"),
            answer(&keys, &[(1, "new"), (4, "a")])
        );
        // One more put, and the three entries of the key are in three
        // bucket files.
        write_numbers(&store, &keys, &[(20, Some("c"))]);
        let stats = store.stats().expect("stats");
        assert_eq!((stats.bucket_files, stats.entries_in_memory), (3, 0));
        assert_eq!(
            store.nearest(&(keys.at)(0), 2).expect("nearest"),
            answer(&keys, &[(1, "new"), (4, "a")])
        );
        assert_eq!(
            store.nearest(&(keys.at)(0), 9).expect("nearest"),
            answer(&keys, &[(1, "new"), (4, "a"), (8, "b"), (20, "c")])
        );
    }

    #[test]
    fn nearest_gives_a_key_that_was_put_again_after_a_delete_with_its_newest_value() {
        nearest_gives_a_key_put_again_after_a_delete(u64_numbers());
        nearest_gives_a_key_put_again_after_a_delete(i64_numbers());
        nearest_gives_a_key_put_again_after_a_delete(float_numbers());
    }

    fn nearest_takes_the_ends_of_the_key_type<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 2);
        let mut held = BTreeMap::new();
        let check = |held: &BTreeMap<K, Vec<u8>>| {
            for key in [&keys.lowest, &keys.highest, &(keys.at)(0)] {
                for k in [1, 2, 4, 10] {
                    assert_eq!(
                        store.nearest(key, k).expect("nearest"),
                        nearest_of(held, key, k),
                        "{key:?} {k}"
                    );
                }
            }
        };
        // Two bucket files and one key in the open bucket.
        for number in [-6, -2, 1, 3, 9] {
            let value = format!("v{number}").into_bytes();
            store.put((keys.at)(number), &value).expect("put");
            held.insert((keys.at)(number), value);
        }
        check(&held);
        assert_eq!(
            store.nearest(&keys.lowest, 1).expect("nearest"),
            answer(&keys, &[(-6, "v-6")])
        );

        // And with the two ends themselves in the store.
        for (key, value) in [(&keys.highest, b"highest"), (&keys.lowest, b"lowest!")] {
            store.put(key.clone(), value).expect("put");
            held.insert(key.clone(), value.to_vec());
        }
        check(&held);
        assert_eq!(
            store.nearest(&keys.lowest, 1).expect("nearest"),
            [(keys.lowest.clone(), b"lowest!".to_vec())]
        );
        assert_eq!(
            store.nearest(&keys.highest, 1).expect("nearest"),
            [(keys.highest.clone(), b"highest".to_vec())]
        );
    }

    #[test]
    fn nearest_takes_the_lowest_and_the_highest_key_of_the_type() {
        nearest_takes_the_ends_of_the_key_type(u64_numbers());
        nearest_takes_the_ends_of_the_key_type(i64_numbers());
        nearest_takes_the_ends_of_the_key_type(float_numbers());
    }

    /// For a float key the highest key is infinity, which is as far from
    /// every other key as from any: the lower keys come first.
    #[test]
    fn nearest_to_an_infinity_gives_the_lowest_keys_first() {
        let keys = float_numbers();
        let folder = folder();
        let store = open_keys::<FloatKey>(&folder, 2);
        write_numbers(
            &store,
            &keys,
            &[(3, Some("a")), (-2, Some("b")), (7, Some("c"))],
        );
        for end in [&keys.lowest, &keys.highest] {
            assert_eq!(
                store.nearest(end, 2).expect("nearest"),
                answer(&keys, &[(-2, "b"), (3, "a")])
            );
        }
    }

    fn nearest_reads_the_files_around_the_key<K: NumberKey>(keys: NumberKeys<K>) {
        let folder = folder();
        let store = open_keys::<K>(&folder, 10);
        for number in 0..1_000 {
            let value = format!("v{number}");
            store.put((keys.at)(number), value.as_bytes()).expect("put");
        }
        // A hundred bucket files: the first holds the keys of 0 to 9, the
        // next those of 10 to 19, and so on.
        let before = store.counts();
        assert_eq!(before.bucket_files, 100);
        assert_eq!(before.files_read_by_nearest, 0);

        // The ten nearest keys are those of 495 to 504, in two files. The
        // file of 500 to 509 holds the key, and the one of 490 to 499 is
        // at the distance of 1. The next, of 510 to 519, is further away
        // than the key of 495, the last of the answer, and is not read.
        let found = store.nearest(&(keys.at)(500), 10).expect("nearest");
        let numbers = [500, 499, 501, 498, 502, 497, 503, 496, 504, 495];
        let expected: Vec<(K, Vec<u8>)> = numbers
            .iter()
            .map(|number| ((keys.at)(*number), format!("v{number}").into_bytes()))
            .collect();
        assert_eq!(found, expected);
        let after = store.counts();
        assert_eq!(after.files_read_by_nearest, 2);
        assert_eq!(after.files_read_by_get, 0);
        assert_eq!(after.files_read_by_scan, 0);

        // One key: the file that holds it, and no other.
        let found = store.nearest(&(keys.at)(205), 1).expect("nearest");
        assert_eq!(found, answer(&keys, &[(205, "v205")]));
        assert_eq!(store.counts().files_read_by_nearest, 3);

        // The key of 209 and the key of 210 are in two files, each at the
        // distance of the other key.
        let found = store.nearest(&(keys.at)(209), 2).expect("nearest");
        assert_eq!(found, answer(&keys, &[(209, "v209"), (208, "v208")]));
        assert_eq!(store.counts().files_read_by_nearest, 5);

        // The count starts again when the store is opened.
        store.close().expect("close");
        let store = open_keys::<K>(&folder, 10);
        assert_eq!(store.counts().files_read_by_nearest, 0);
        assert_eq!(
            store.nearest(&(keys.at)(500), 10).expect("nearest"),
            expected
        );
        assert_eq!(store.counts().files_read_by_nearest, 2);
    }

    #[test]
    fn nearest_reads_only_the_bucket_files_around_the_key_and_counts_them() {
        nearest_reads_the_files_around_the_key(u64_numbers());
        nearest_reads_the_files_around_the_key(i64_numbers());
        nearest_reads_the_files_around_the_key(float_numbers());
    }

    /// The open buckets are looked into from the one that owns the key
    /// outwards, and the answer is right whichever of them hold the keys.
    #[test]
    fn nearest_finds_the_keys_of_several_open_buckets() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 8);
        let mut held = BTreeMap::new();
        // 61 is not a multiple of the capacity, so entries stay in memory.
        for step in 0..61u64 {
            let key = (step * 37) % 101;
            let value = format!("v{step}").into_bytes();
            store.put(key, &value).expect("put");
            held.insert(key, value);
        }
        for key in [5u64, 40, 77] {
            store.delete(key).expect("delete");
            held.remove(&key);
        }
        let stats = store.stats().expect("stats");
        assert_eq!(stats.open_buckets, 8);
        assert!(stats.entries_in_memory > 0);
        for key in (0..=110).chain([u64::MAX]) {
            for k in [1, 2, 5, 30, 100] {
                assert_eq!(
                    store.nearest(&key, k).expect("nearest"),
                    nearest_of(&held, &key, k),
                    "{key} {k}"
                );
            }
        }
    }

    #[test]
    fn nearest_returns_the_error_of_a_bucket_file_it_cannot_read() {
        let folder = folder();
        let store = open_with_capacity(&folder, 2);
        for key in [10u64, 20, 30, 40, 25] {
            store.put(key, format!("v{key}").as_bytes()).expect("put");
        }
        // bucket-000001 holds 10 to 20, bucket-000002 holds 30 to 40, and 25
        // is in the open bucket.
        std::fs::remove_file(folder.path().join("bucket-000002")).expect("remove the file");
        // A search that stops before the missing file still works.
        assert_eq!(
            store.nearest(&12, 2).expect("nearest"),
            pairs(&[(10, "v10"), (20, "v20")])
        );
        // One that needs it returns the error, as a scan does.
        assert!(matches!(store.nearest(&38, 1), Err(Error::BucketFile(_))));
        assert!(matches!(
            store.scan(range(38, 38)),
            Err(Error::BucketFile(_))
        ));
    }

    #[test]
    fn nearest_gives_the_store_of_the_moment_it_took_its_view() {
        let folder = folder();
        let store = open_with_buckets(&folder, 2, 4);
        for key in [10u64, 20, 30] {
            store.put(key, b"first").expect("put");
        }
        // The keys 10 and 20 are in a bucket file, the key 30 is in memory.
        assert_eq!(store.counts().bucket_files, 1);
        let view = store.nearest_snapshot(&22, 3);

        // Flushes, splits of ranges and a nearer key: every key is put
        // again or deleted.
        store.delete(20).expect("delete");
        for key in [10u64, 30, 22, 21, 23, 24, 25, 26] {
            store.put(key, b"later").expect("put");
        }
        assert!(store.state().open.count() > 1);
        assert!(store.counts().bucket_files > 3);

        // The second step reads the files of the first, and gives the
        // store as it was then.
        assert_eq!(
            store.read_nearest(view, &22, 3).expect("read the files"),
            pairs(&[(20, "first"), (30, "first"), (10, "first")])
        );
        assert_eq!(store.counts().files_read_by_nearest, 1);
        // A search that starts now gives the store of now.
        assert_eq!(
            store.nearest(&22, 3).expect("nearest"),
            pairs(&[(22, "later"), (21, "later"), (23, "later")])
        );
    }

    #[test]
    fn nearest_runs_while_other_threads_write_and_read() {
        let folder = folder();
        let store = open_with_buckets(&folder, 4, 4);
        // The keys below 1,000 are there before the threads start and are
        // never written again. The writer puts keys from 2,000 up.
        for key in 0..200u64 {
            store.put(key, &key.to_le_bytes()).expect("put");
        }
        let expected: Vec<(u64, Vec<u8>)> = [100u64, 99, 101, 98, 102]
            .iter()
            .map(|key| (*key, key.to_le_bytes().to_vec()))
            .collect();
        thread::scope(|scope| {
            scope.spawn(|| {
                for key in 2_000..2_400u64 {
                    store.put(key, &key.to_le_bytes()).expect("put");
                    if key % 7 == 0 {
                        store.delete(key - 3).expect("delete");
                    }
                }
            });
            for _ in 0..2 {
                scope.spawn(|| {
                    for _ in 0..100 {
                        assert_eq!(store.nearest(&100, 5).expect("nearest"), expected);
                        // Near the keys that are written: every answer is
                        // in the order of the distance, with the value of
                        // its key.
                        let found = store.nearest(&2_200, 8).expect("nearest");
                        let distances: Vec<u64> =
                            found.iter().map(|(key, _)| key.abs_diff(2_200)).collect();
                        assert!(distances.is_sorted(), "{found:?}");
                        for (key, value) in &found {
                            assert_eq!(value, &key.to_le_bytes());
                        }
                        assert_eq!(
                            store.get(&50).expect("get"),
                            Some(50u64.to_le_bytes().to_vec())
                        );
                    }
                });
            }
        });
        assert_eq!(store.nearest(&100, 5).expect("nearest"), expected);
    }
}
