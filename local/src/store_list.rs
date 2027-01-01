//! The store list: the state of a store at a save point, written to one
//! file.
//!
//! A save point of the store, [`Store::close`](crate::Store::close) for
//! example, writes the list into the store's folder as the file
//! `store-list`, and [`Store::open`](crate::Store::open) loads it. With the list a store knows its bucket files and their key
//! ranges without reading any of them, and it knows which part of the key
//! space each of its open buckets owned.
//!
//! # The file format, version 3
//!
//! Every number has a fixed size and is in little-endian byte order. A key
//! is the bytes [`Key::write_to`] writes for it: 8 bytes for a number key,
//! and the length and the bytes of a text key.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLISTORE"
//! 4          the format version, u32: 3
//! 1          the key type of the store, u8: the number `KeyType::tag` gives
//! 8          the next bucket id, u64: the id the next bucket file gets
//! 8          the next sequence number, u64: the one the next entry gets
//! 8          the number of bucket files, u64
//! ...        the bucket files, one after the other, in ascending order of id
//! 8          the number of open buckets, u64: at least 1
//! ...        the starts, one key fewer than open buckets, in ascending order
//! 4          the checksum, u32: the CRC-32 of every byte before it
//! ```
//!
//! One bucket file:
//!
//! ```text
//! bytes      what
//! 8          the bucket id, u64; the file is named after it
//! ...        the lowest key in the bucket, a key
//! ...        the highest key in the bucket, a key
//! ```
//!
//! One start is one key: the lowest key of the part of the key space one
//! open bucket owns. The first open bucket has no start, because it owns
//! every key below the first start; each of the others owns the keys from
//! its start up to the start of the next, and the last owns every key from
//! its start on. So no two starts are equal, and a store with one open
//! bucket has no start.
//!
//! The checksum is the CRC-32 of the bucket file (polynomial `0xEDB88320`,
//! reflected). It is the last four bytes of the file.
//!
//! Bucket ids and sequence numbers start at 1, so both "next" numbers are at
//! least 1, and every bucket id in the list is below the next bucket id.
//!
//! The list is read with the key type it is expected to have. A list of
//! another key type is refused, and so is one with a byte that is the
//! number of no key type. The checksum is checked before any key is read.
//!
//! # Version 2
//!
//! A list of version 2 has no key type: the next bucket id follows the
//! format version. Its keys are `u64` keys, 8 bytes each. In place of the
//! starts it has the owned ranges, as many as open buckets, in ascending
//! order. One owned range, the part of the key space one open bucket owns:
//!
//! ```text
//! bytes      what
//! 8          the lowest key of the range, u64
//! 8          the highest key of the range, u64
//! ```
//!
//! The owned ranges do not overlap and together cover every key: the first
//! starts at 0, each of the others starts one above the end of the range
//! before it, and the last ends at the highest key, `u64::MAX`.
//!
//! It is read as a list of `u64` keys, and the lowest key of every owned
//! range but the first is a start. Version 2 is read and never written.
//!
//! # Version 1
//!
//! A list of version 1 is one of version 2 with no number of open buckets
//! and no owned ranges: the checksum follows the bucket files. It was
//! written by a store with one open bucket, and it is read as a list of
//! `u64` keys with one open bucket, which has no start. Version 1 is read
//! and never written.
//!
//! # The names
//!
//! The list is the file `store-list`. It is written under the temporary name
//! `store-list.tmp` first, in the same folder, and forced to disk. That file
//! is then closed and renamed to `store-list`, so a list from an earlier
//! close is replaced as a whole, and a crash never leaves a half-written
//! list under the real name. A crash can leave a file `store-list.tmp`:
//! [`Store::open`](crate::Store::open) removes it.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use pli_engine::{crc32, BucketId, Interval, Key, KeyError, KeyType};

/// The name of the list in the store's folder.
pub(crate) const FILE_NAME: &str = "store-list";

/// The name the list is written under before it gets its own.
pub(crate) const TEMPORARY_FILE_NAME: &str = "store-list.tmp";

/// The first bytes of every store list.
const MARKER: [u8; 8] = *b"PLISTORE";

/// The format version this code writes.
const VERSION: u32 = 3;

/// The format version before it, which this code still reads: a list of
/// `u64` keys with no key type, and with owned ranges in place of starts.
const VERSION_2: u32 = 2;

/// The first format version, which this code still reads: a list of `u64`
/// keys with no key type and no owned ranges.
const VERSION_1: u32 = 1;

/// The bytes of the three numbers before the bucket files: next bucket id,
/// next sequence number and number of bucket files.
const NUMBERS_LEN: usize = 8 + 8 + 8;

/// The bytes of the checksum at the end.
const CHECKSUM_LEN: usize = 4;

/// The state of a store of keys of the type `K` at a save point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreList<K: Key = u64> {
    /// Every bucket file with its key range, in ascending order of id.
    pub(crate) buckets: Vec<(BucketId, Interval<K>)>,
    /// The starts of the open buckets, as
    /// [`OpenBuckets::starts`](pli_engine::OpenBuckets::starts) gives them:
    /// the lowest key of every open bucket but the first, in ascending
    /// order. A store with one open bucket has none.
    pub(crate) open_starts: Vec<K>,
    /// The id the next bucket file gets.
    pub(crate) next_bucket_id: u64,
    /// The sequence number the next entry gets.
    pub(crate) next_sequence: u64,
}

/// Why the list of a store's state could not be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreListError {
    /// The file does not start with the marker, so it is not a store list.
    BadMarker,
    /// The list has a format version this code does not know.
    UnknownVersion(u32),
    /// The file ends before the list is complete.
    Truncated,
    /// The checksum does not match the content: the file is damaged.
    ChecksumMismatch,
    /// The checksum matches, but the content cannot be the state of a store:
    /// a key range with its low end above its high end, for example, or
    /// starts of open buckets that are not in ascending order.
    Invalid,
    /// The list holds keys of another key type than the one it was read as.
    /// A list of version 1 or 2 holds `u64` keys.
    WrongKeyType {
        /// The key type of the file.
        file: KeyType,
        /// The key type the list was read as.
        expected: KeyType,
    },
    /// The list names a key type this code does not know. This is the byte
    /// the file has for it.
    UnknownKeyType(u8),
    /// The bytes of a key of the list are not a key of its key type: text
    /// that is not UTF-8, or the bits of a "not a number".
    BadKey(KeyError),
}

impl fmt::Display for StoreListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreListError::BadMarker => write!(f, "the file is not a store list"),
            StoreListError::UnknownVersion(version) => {
                write!(f, "the list has the unknown format version {version}")
            }
            StoreListError::Truncated => write!(f, "the list is cut short"),
            StoreListError::ChecksumMismatch => {
                write!(f, "the list is damaged: its checksum does not match")
            }
            StoreListError::Invalid => write!(f, "the list does not describe a store"),
            StoreListError::WrongKeyType { file, expected } => write!(
                f,
                "the list holds keys of the type {}, and keys of the type {} were expected",
                file.name(),
                expected.name()
            ),
            StoreListError::UnknownKeyType(tag) => {
                write!(f, "the list has the unknown key type {tag}")
            }
            StoreListError::BadKey(error) => {
                write!(f, "the list has a key that cannot be read: {error}")
            }
        }
    }
}

impl std::error::Error for StoreListError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreListError::BadKey(error) => Some(error),
            _ => None,
        }
    }
}

/// Writes the list into `folder`, in format version 3, in place of the list
/// that may be there, and forces it to disk.
///
/// The list is written under its temporary name and forced to disk, the file
/// is closed, and then it is renamed to its real name. The rename replaces
/// the list of an earlier close as a whole, and a file left under the
/// temporary name by a write that did not finish is replaced too. Forcing
/// the folder to disk, which makes the rename safe, is left to the caller.
pub(crate) fn write_store_list<K: Key>(folder: &Path, list: &StoreList<K>) -> io::Result<()> {
    let temporary = folder.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary)?;
    file.write_all(&encode(list))?;
    file.sync_all()?;
    // The file is closed before it is renamed: Windows does not rename a
    // file that is open.
    drop(file);
    fs::rename(temporary, folder.join(FILE_NAME))
}

/// Reads the list in `folder` as a list of keys of the type `K`. Returns
/// `None` when the folder has no list.
///
/// A list of another key type is refused with
/// [`StoreListError::WrongKeyType`]. A list of version 1 or 2 holds `u64`
/// keys, so it is read only as a list of `u64` keys.
pub(crate) fn read_store_list<K: Key>(folder: &Path) -> Result<Option<StoreList<K>>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(decode(&bytes)?))
}

/// The bytes of the file of this list, in version 3.
fn encode<K: Key>(list: &StoreList<K>) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.push(K::TYPE.tag());
    bytes.extend_from_slice(&list.next_bucket_id.to_le_bytes());
    bytes.extend_from_slice(&list.next_sequence.to_le_bytes());
    bytes.extend_from_slice(&(list.buckets.len() as u64).to_le_bytes());
    for (id, interval) in &list.buckets {
        bytes.extend_from_slice(&id.0.to_le_bytes());
        interval.low().write_to(&mut bytes);
        interval.high().write_to(&mut bytes);
    }
    // One open bucket more than there are starts: the first has none.
    bytes.extend_from_slice(&(list.open_starts.len() as u64 + 1).to_le_bytes());
    for start in &list.open_starts {
        start.write_to(&mut bytes);
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// Reads the file of the list in `folder` and returns the key type of the
/// list, which is at its start: the one a list of version 3 names, and `u64` for a list of version
/// 1 or 2. Returns `None` when the folder has no list.
///
/// Only the marker, the version and the key type are judged, so the checksum
/// is not checked: this says which key type [`read_store_list`] is to be
/// told, and not that the list is sound.
pub(crate) fn read_store_list_key_type(folder: &Path) -> Result<Option<KeyType>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let (_, key_type, _) = read_start(&bytes)?;
    Ok(Some(key_type))
}

/// Reads the start of the bytes of a list: the marker, the format version
/// and, in a list of version 3, the key type. Returns the version, the key
/// type, and the bytes after them.
fn read_start(bytes: &[u8]) -> Result<(u32, KeyType, Reader<'_>), StoreListError> {
    let marker_read = &bytes[..bytes.len().min(MARKER.len())];
    if !MARKER.starts_with(marker_read) {
        return Err(StoreListError::BadMarker);
    }
    let mut rest = Reader(bytes);
    rest.take(MARKER.len())?;
    let version = rest.u32()?;
    let key_type = match version {
        VERSION => {
            let tag = rest.u8()?;
            KeyType::from_tag(tag).ok_or(StoreListError::UnknownKeyType(tag))?
        }
        // A list from before the key type was in the file holds `u64` keys.
        VERSION_2 | VERSION_1 => KeyType::U64,
        unknown => return Err(StoreListError::UnknownVersion(unknown)),
    };
    Ok((version, key_type, rest))
}

/// The list in the bytes of its file, read as a list of keys of the type
/// `K`.
fn decode<K: Key>(bytes: &[u8]) -> Result<StoreList<K>, StoreListError> {
    let (version, key_type, rest) = read_start(bytes)?;
    if key_type != K::TYPE {
        return Err(StoreListError::WrongKeyType {
            file: key_type,
            expected: K::TYPE,
        });
    }
    // Where the next bucket id starts.
    let start = bytes.len() - rest.0.len();
    if bytes.len() < start + NUMBERS_LEN + CHECKSUM_LEN {
        return Err(StoreListError::Truncated);
    }

    // The checksum is the last four bytes. Everything before it is content.
    let (content, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let checksum = Reader(checksum).u32()?;
    // The checksum is checked here, before any key is read. It is judged
    // only after the content is walked, so that a file that ends too early
    // is reported as cut short.
    let sound = crc32(content) == checksum;
    let key = |rest: &mut Reader| match rest.key::<K>() {
        Ok(key) => Ok(key),
        Err(KeyError::Truncated) => Err(StoreListError::Truncated),
        // A damaged list is reported as damaged, a whole one by the key
        // that cannot be read.
        Err(error) if sound => Err(StoreListError::BadKey(error)),
        Err(_) => Err(StoreListError::ChecksumMismatch),
    };

    let mut rest = Reader(&content[start..]);
    let next_bucket_id = rest.u64()?;
    let next_sequence = rest.u64()?;
    let count = rest.u64()?;
    let mut read: Vec<(u64, K, K)> = Vec::new();
    for _ in 0..count {
        read.push((rest.u64()?, key(&mut rest)?, key(&mut rest)?));
    }
    // What the list says of its open buckets.
    let open = match version {
        VERSION => {
            let open_buckets = rest.u64()?;
            let mut starts = Vec::new();
            for _ in 1..open_buckets {
                starts.push(key(&mut rest)?);
            }
            Open::Starts {
                open_buckets,
                starts,
            }
        }
        VERSION_2 => {
            let mut ranges = Vec::new();
            for _ in 0..rest.u64()? {
                ranges.push((rest.u64()?, rest.u64()?));
            }
            Open::Ranges(ranges)
        }
        // A list of version 1 has one open bucket, which owns every key.
        _ => Open::Ranges(vec![(0, u64::MAX)]),
    };
    if !rest.0.is_empty() || !sound {
        return Err(StoreListError::ChecksumMismatch);
    }

    // The bytes are the ones that were written. Are they a store's state?
    if next_bucket_id == 0 || next_sequence == 0 {
        return Err(StoreListError::Invalid);
    }
    let mut buckets = Vec::with_capacity(read.len());
    let mut last_id = 0;
    for (id, low, high) in read {
        if id <= last_id || id >= next_bucket_id {
            return Err(StoreListError::Invalid);
        }
        let interval = Interval::new(low, high).ok_or(StoreListError::Invalid)?;
        buckets.push((BucketId(id), interval));
        last_id = id;
    }
    let open_starts = match open {
        Open::Starts {
            open_buckets,
            starts,
        } => {
            // At least one open bucket, and starts in ascending order with
            // no two equal.
            if open_buckets == 0 || starts.windows(2).any(|pair| pair[0] >= pair[1]) {
                return Err(StoreListError::Invalid);
            }
            starts
        }
        Open::Ranges(ranges) => {
            // The owned ranges cover every key, one after the other.
            let mut next_low = Some(0);
            for &(low, high) in &ranges {
                if next_low != Some(low) || low > high {
                    return Err(StoreListError::Invalid);
                }
                next_low = high.checked_add(1);
            }
            if ranges.is_empty() || next_low.is_some() {
                return Err(StoreListError::Invalid);
            }
            // The low end of every range but the first is a start.
            ranges
                .iter()
                .skip(1)
                .map(|&(low, _)| key_of_u64(low))
                .collect()
        }
    };
    Ok(StoreList {
        buckets,
        open_starts,
        next_bucket_id,
        next_sequence,
    })
}

/// What a list says of its open buckets, as it was read.
enum Open<K> {
    /// A list of version 3: the number of open buckets and their starts.
    Starts { open_buckets: u64, starts: Vec<K> },
    /// A list of version 1 or 2: the lowest and the highest key of every
    /// owned range.
    Ranges(Vec<(u64, u64)>),
}

/// A key of a list of version 1 or 2 as a key of the type `K`. Such a list
/// holds `u64` keys and is read only as a list of them, so `K` is `u64`
/// here, and the key has the bytes of the number.
fn key_of_u64<K: Key>(number: u64) -> K {
    let (key, _) = K::read_from(&number.to_le_bytes()).expect("a u64 key is any eight bytes");
    key
}

/// The bytes not read yet.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// The next `length` bytes, or `Truncated` when fewer are left.
    fn take(&mut self, length: usize) -> Result<&'a [u8], StoreListError> {
        if self.0.len() < length {
            return Err(StoreListError::Truncated);
        }
        let (taken, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, StoreListError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, StoreListError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, StoreListError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }

    /// The next key, as [`Key::write_to`] wrote it.
    fn key<K: Key>(&mut self) -> Result<K, KeyError> {
        let (key, length) = K::read_from(self.0)?;
        self.0 = &self.0[length..];
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pli_engine::FloatKey;

    /// Where the numbers before the bucket files start in a list of
    /// version 3, and where its first bucket file starts.
    const NUMBERS: usize = MARKER.len() + 4 + 1;
    const FIRST_BUCKET: usize = NUMBERS + NUMBERS_LEN;

    /// The key with the number `number`, of any key type: the number for a
    /// number key, and its four digits for a text key. A higher number
    /// gives a higher key.
    fn key<K: Key>(number: u32) -> K {
        K::from_text(&format!("{number:04}")).expect("a key")
    }

    fn interval<K: Key>(low: u32, high: u32) -> Interval<K> {
        Interval::new(key(low), key(high)).expect("low <= high")
    }

    /// A list with three bucket files and four open buckets.
    fn sample<K: Key>() -> StoreList<K> {
        StoreList {
            buckets: vec![
                (BucketId(1), interval(10, 20)),
                (BucketId(2), interval(0, 9999)),
                (BucketId(5), interval(7, 7)),
            ],
            open_starts: vec![key(100), key(101), key(5000)],
            next_bucket_id: 6,
            next_sequence: 1234,
        }
    }

    /// The bytes with a checksum added at their end.
    fn checksum_added(mut bytes: Vec<u8>) -> Vec<u8> {
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// The bytes with the checksum at their end set to match the content.
    fn with_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
        bytes.truncate(bytes.len() - CHECKSUM_LEN);
        checksum_added(bytes)
    }

    /// The bytes of the `u64` sample with the eight bytes at `offset`
    /// replaced by `number`, and a checksum that matches.
    fn sample_with(offset: usize, number: u64) -> Vec<u8> {
        let mut bytes = encode(&sample::<u64>());
        bytes[offset..offset + 8].copy_from_slice(&number.to_le_bytes());
        with_checksum(bytes)
    }

    /// The bytes of a list of version 3, laid out by hand: next bucket id
    /// 100, next sequence number 9, these bucket files with their lowest
    /// and highest key, this number of open buckets and these starts. They
    /// are written as they are, valid or not.
    fn version_3<K: Key>(buckets: &[(u64, K, K)], open_buckets: u64, starts: &[K]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLISTORE");
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.push(K::TYPE.tag());
        bytes.extend_from_slice(&100u64.to_le_bytes());
        bytes.extend_from_slice(&9u64.to_le_bytes());
        bytes.extend_from_slice(&(buckets.len() as u64).to_le_bytes());
        for (id, low, high) in buckets {
            bytes.extend_from_slice(&id.to_le_bytes());
            low.write_to(&mut bytes);
            high.write_to(&mut bytes);
        }
        bytes.extend_from_slice(&open_buckets.to_le_bytes());
        for start in starts {
            start.write_to(&mut bytes);
        }
        checksum_added(bytes)
    }

    /// The bytes of a list of version 2: the format before the key type,
    /// with `u64` keys and owned ranges. With no ranges at all, not even
    /// their number, it is a list of version 1: the format before the owned
    /// ranges.
    fn before_version_3(
        version: u32,
        next_bucket_id: u64,
        next_sequence: u64,
        buckets: &[(u64, u64, u64)],
        ranges: Option<&[(u64, u64)]>,
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLISTORE");
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.extend_from_slice(&next_bucket_id.to_le_bytes());
        bytes.extend_from_slice(&next_sequence.to_le_bytes());
        bytes.extend_from_slice(&(buckets.len() as u64).to_le_bytes());
        for &(id, low, high) in buckets {
            bytes.extend_from_slice(&id.to_le_bytes());
            bytes.extend_from_slice(&low.to_le_bytes());
            bytes.extend_from_slice(&high.to_le_bytes());
        }
        if let Some(ranges) = ranges {
            bytes.extend_from_slice(&(ranges.len() as u64).to_le_bytes());
            for &(low, high) in ranges {
                bytes.extend_from_slice(&low.to_le_bytes());
                bytes.extend_from_slice(&high.to_le_bytes());
            }
        }
        checksum_added(bytes)
    }

    fn version_1(next_bucket_id: u64, next_sequence: u64, buckets: &[(u64, u64, u64)]) -> Vec<u8> {
        before_version_3(1, next_bucket_id, next_sequence, buckets, None)
    }

    fn version_2(
        next_bucket_id: u64,
        next_sequence: u64,
        buckets: &[(u64, u64, u64)],
        ranges: &[(u64, u64)],
    ) -> Vec<u8> {
        before_version_3(2, next_bucket_id, next_sequence, buckets, Some(ranges))
    }

    /// Runs the check once for each of the four key types.
    macro_rules! for_every_key_type {
        ($check:ident) => {
            $check::<u64>();
            $check::<i64>();
            $check::<FloatKey>();
            $check::<String>();
        };
    }

    fn a_list_comes_back<K: Key>() {
        let list = sample::<K>();
        assert_eq!(list.open_starts.len(), 3, "four open buckets");
        assert_eq!(decode(&encode(&list)), Ok(list.clone()));

        let folder = tempfile::tempdir().expect("a temporary folder");
        write_store_list(folder.path(), &list).expect("write the list");
        let read = read_store_list::<K>(folder.path()).expect("read the list");
        assert_eq!(read, Some(list));
    }

    #[test]
    fn a_list_with_bucket_files_and_several_open_buckets_is_written_and_read_back() {
        for_every_key_type!(a_list_comes_back);
    }

    fn a_list_with_one_open_bucket_comes_back<K: Key>() {
        let list = StoreList::<K> {
            open_starts: Vec::new(),
            ..sample()
        };
        let bytes = encode(&list);
        // The number of open buckets, 1, is the last thing before the
        // checksum: no start follows it.
        let count = bytes.len() - CHECKSUM_LEN - 8;
        assert_eq!(bytes[count..count + 8], 1u64.to_le_bytes());
        assert_eq!(decode(&bytes), Ok(list));

        // The list of a store with no bucket file either.
        let list = StoreList::<K> {
            buckets: Vec::new(),
            open_starts: Vec::new(),
            next_bucket_id: 1,
            next_sequence: 1,
        };
        assert_eq!(decode(&encode(&list)), Ok(list));
    }

    #[test]
    fn a_list_with_one_open_bucket_has_no_start() {
        for_every_key_type!(a_list_with_one_open_bucket_comes_back);
    }

    fn a_list_cut_short_is_refused<K: Key>() {
        let good = encode(&sample::<K>());
        // Cut inside the marker, the version, the key type, the numbers,
        // the bucket files, the starts and the checksum: at every length.
        for length in 0..good.len() {
            assert_eq!(
                decode::<K>(&good[..length]),
                Err(StoreListError::Truncated),
                "length {length}"
            );
        }
    }

    #[test]
    fn a_list_cut_short_at_any_length_is_refused() {
        for_every_key_type!(a_list_cut_short_is_refused);
    }

    fn a_changed_byte_is_refused<K: Key>() {
        let good = encode(&sample::<K>());
        for position in 0..good.len() {
            let mut bytes = good.clone();
            bytes[position] ^= 0x10;
            assert!(decode::<K>(&bytes).is_err(), "byte {position}");
        }
    }

    #[test]
    fn a_change_of_any_one_byte_is_refused() {
        for_every_key_type!(a_changed_byte_is_refused);
    }

    fn starts_out_of_order_are_refused<K: Key>() {
        let starts_read = |open_buckets: u64, starts: &[u32]| {
            let starts: Vec<K> = starts.iter().map(|&start| key(start)).collect();
            let bucket = (1, key(10), key(20));
            decode::<K>(&version_3(&[bucket], open_buckets, &starts)).map(|list| list.open_starts)
        };
        let invalid = Err(StoreListError::Invalid);
        assert_eq!(starts_read(1, &[]), Ok(Vec::new()));
        assert_eq!(starts_read(3, &[5, 6]), Ok(vec![key(5), key(6)]));
        assert_eq!(starts_read(3, &[6, 5]), invalid, "descending");
        assert_eq!(starts_read(3, &[5, 5]), invalid, "two equal");
        assert_eq!(starts_read(4, &[5, 7, 6]), invalid, "the last two");
        assert_eq!(starts_read(4, &[5, 6, 6]), invalid, "the last two equal");
        assert_eq!(starts_read(0, &[]), invalid, "no open bucket");
        // A number of open buckets that does not fit the starts.
        assert_eq!(
            starts_read(2, &[5, 6]),
            Err(StoreListError::ChecksumMismatch),
            "a start too many"
        );
        assert_eq!(
            starts_read(4, &[5, 6]),
            Err(StoreListError::Truncated),
            "a start too few"
        );
    }

    #[test]
    fn starts_that_are_not_ascending_are_refused() {
        for_every_key_type!(starts_out_of_order_are_refused);
    }

    fn a_bucket_file_with_its_lowest_key_above_its_highest_is_refused<K: Key>() {
        let read = |low: u32, high: u32| {
            let buckets: [(u64, K, K); 2] = [(1, key(1), key(2)), (2, key(low), key(high))];
            decode::<K>(&version_3(&buckets, 2, &[key(5)])).map(|list| list.buckets)
        };
        assert_eq!(
            read(20, 20),
            Ok(vec![
                (BucketId(1), interval(1, 2)),
                (BucketId(2), interval(20, 20))
            ])
        );
        assert_eq!(read(21, 20), Err(StoreListError::Invalid));
    }

    #[test]
    fn a_key_range_with_its_low_end_above_its_high_end_is_refused() {
        for_every_key_type!(a_bucket_file_with_its_lowest_key_above_its_highest_is_refused);
    }

    /// What reading these bytes as a list of keys of the type `K` gives:
    /// nothing for a list that is read, and the error otherwise.
    fn refusal<K: Key>(bytes: &[u8]) -> Option<StoreListError> {
        decode::<K>(bytes).err()
    }

    /// The refusals of these bytes read as each of the four key types:
    /// `u64`, `i64`, float and text.
    fn refusals(bytes: &[u8]) -> [Option<StoreListError>; 4] {
        [
            refusal::<u64>(bytes),
            refusal::<i64>(bytes),
            refusal::<FloatKey>(bytes),
            refusal::<String>(bytes),
        ]
    }

    const KEY_TYPES: [KeyType; 4] = [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text];

    fn a_list_is_read_only_as_its_own_key_type<K: Key>() {
        let bytes = encode(&sample::<K>());
        // The byte after the version is the key type.
        assert_eq!(bytes[8..12], 3u32.to_le_bytes());
        assert_eq!(bytes[12], K::TYPE.tag());
        let expected = KEY_TYPES.map(|expected| {
            (expected != K::TYPE).then_some(StoreListError::WrongKeyType {
                file: K::TYPE,
                expected,
            })
        });
        assert_eq!(refusals(&bytes), expected);

        // The key type is judged by the byte alone: with the byte of
        // another type, the list is one of that type.
        for other in KEY_TYPES {
            let mut changed = bytes.clone();
            changed[12] = other.tag();
            let error = refusal::<K>(&with_checksum(changed));
            let wrong = StoreListError::WrongKeyType {
                file: other,
                expected: K::TYPE,
            };
            assert_eq!(error, (other != K::TYPE).then_some(wrong));
        }
    }

    #[test]
    fn a_list_of_another_key_type_is_refused() {
        for_every_key_type!(a_list_is_read_only_as_its_own_key_type);
    }

    #[test]
    fn the_message_of_a_wrong_key_type_names_both_types_on_one_line() {
        for file in KEY_TYPES {
            for expected in KEY_TYPES {
                let message = StoreListError::WrongKeyType { file, expected }.to_string();
                assert_eq!(
                    message,
                    format!(
                        "the list holds keys of the type {}, and keys of the type {} were expected",
                        file.name(),
                        expected.name()
                    )
                );
                assert_eq!(message.lines().count(), 1);
            }
        }
    }

    #[test]
    fn a_list_of_version_1_or_2_is_read_only_as_u64() {
        let from_u64 = |expected| StoreListError::WrongKeyType {
            file: KeyType::U64,
            expected,
        };
        let expected = [
            None,
            Some(from_u64(KeyType::I64)),
            Some(from_u64(KeyType::Float)),
            Some(from_u64(KeyType::Text)),
        ];
        let buckets = [(1, 10, 20), (3, 5, 7)];
        assert_eq!(refusals(&version_1(4, 9, &buckets)), expected);
        let ranges = [(0, 99), (100, u64::MAX)];
        assert_eq!(refusals(&version_2(4, 9, &buckets, &ranges)), expected);
    }

    fn an_unknown_key_type_is_refused<K: Key>() {
        for tag in [0u8, 5, 9, 200, 255] {
            let mut bytes = encode(&sample::<K>());
            bytes[12] = tag;
            assert_eq!(
                refusal::<K>(&with_checksum(bytes)),
                Some(StoreListError::UnknownKeyType(tag))
            );
        }
    }

    #[test]
    fn an_unknown_key_type_is_refused_and_named() {
        for_every_key_type!(an_unknown_key_type_is_refused);
        let message = StoreListError::UnknownKeyType(200).to_string();
        assert_eq!(message, "the list has the unknown key type 200");
        assert_eq!(message.lines().count(), 1);
    }

    /// The bytes of a list of version 3 of the key type `K` with one bucket
    /// file, whose lowest key is `low` and whose highest is `high`, and
    /// three open buckets with the starts `first` and `second`. The keys
    /// are bytes, so they need not be keys.
    fn with_keys<K: Key>(low: &[u8], high: &[u8], first: &[u8], second: &[u8]) -> Vec<u8> {
        let mut bytes = encode(&StoreList::<K> {
            buckets: Vec::new(),
            open_starts: Vec::new(),
            next_bucket_id: 2,
            next_sequence: 1,
        });
        bytes.truncate(NUMBERS + 16);
        bytes.extend_from_slice(&1u64.to_le_bytes());
        bytes.extend_from_slice(&1u64.to_le_bytes());
        bytes.extend_from_slice(low);
        bytes.extend_from_slice(high);
        bytes.extend_from_slice(&3u64.to_le_bytes());
        bytes.extend_from_slice(first);
        bytes.extend_from_slice(second);
        checksum_added(bytes)
    }

    /// The bytes `Key::write_to` writes for a key.
    fn bytes_of<K: Key>(key: &K) -> Vec<u8> {
        let mut bytes = Vec::new();
        key.write_to(&mut bytes);
        bytes
    }

    /// Checks that a list with the bytes `bad` in the place of any one of
    /// its keys is refused as a bad key with this cause, and as a damaged
    /// list when its checksum does not match either.
    fn a_bad_key_is_refused<K: Key>(bad: &[u8], cause: KeyError) {
        let keys: [Vec<u8>; 4] = [1, 2, 3, 4].map(|number| bytes_of(&key::<K>(number)));
        let good = with_keys::<K>(&keys[0], &keys[1], &keys[2], &keys[3]);
        assert!(decode::<K>(&good).is_ok());
        for place in 0..4 {
            let mut keys = keys.clone();
            keys[place] = bad.to_vec();
            let mut bytes = with_keys::<K>(&keys[0], &keys[1], &keys[2], &keys[3]);
            assert_eq!(
                decode::<K>(&bytes),
                Err(StoreListError::BadKey(cause)),
                "key {place}"
            );
            // The checksum is checked before the key is read: with a wrong
            // one the list is damaged, and no key of it is reported.
            let last = bytes.len() - 1;
            bytes[last] ^= 0x01;
            assert_eq!(
                decode::<K>(&bytes),
                Err(StoreListError::ChecksumMismatch),
                "key {place}"
            );
        }
    }

    #[test]
    fn a_key_whose_bytes_cannot_be_read_is_refused() {
        // A number key of a whole number is any eight bytes, so only float
        // and text keys can have bytes that are no key.
        let not_a_number = f64::NAN.to_bits().to_le_bytes();
        a_bad_key_is_refused::<FloatKey>(&not_a_number, KeyError::NotANumber);
        // Two bytes, which are not UTF-8.
        a_bad_key_is_refused::<String>(&[2, 0, 0, 0, 0xC3, 0x28], KeyError::NotUtf8);

        // The same eight bytes are a key of both whole number types.
        for bytes in [not_a_number, [0xFF; 8]] {
            let list = with_keys::<u64>(&[0; 8], &bytes, &[1; 8], &[2; 8]);
            assert!(decode::<u64>(&list).is_ok());
            let lowest = i64::MIN.to_le_bytes();
            let list = with_keys::<i64>(&lowest, &bytes, &[1; 8], &[2; 8]);
            assert!(decode::<i64>(&list).is_ok());
        }
    }

    #[test]
    fn the_message_of_a_bad_key_says_why_on_one_line() {
        for cause in [KeyError::Truncated, KeyError::NotUtf8, KeyError::NotANumber] {
            let error = StoreListError::BadKey(cause);
            let message = error.to_string();
            assert_eq!(
                message,
                format!("the list has a key that cannot be read: {cause}")
            );
            assert_eq!(message.lines().count(), 1);
            let source = std::error::Error::source(&error).expect("the key error");
            assert_eq!(source.to_string(), cause.to_string());
        }
    }

    #[test]
    fn writing_a_list_replaces_the_list_before_it_and_leaves_one_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut list = sample::<u64>();
        write_store_list(folder.path(), &list).expect("write the list");
        list.buckets.push((BucketId(6), interval(1, 2)));
        list.next_bucket_id = 7;
        write_store_list(folder.path(), &list).expect("write the list again");

        let read = read_store_list(folder.path()).expect("read the list");
        assert_eq!(read, Some(list));
        let names: Vec<_> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .collect();
        assert_eq!(names, [FILE_NAME]);
    }

    #[test]
    fn a_leftover_temporary_file_does_not_stop_a_later_write_of_the_list() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // Longer than the list, so bytes of it would stay if it were not
        // replaced as a whole.
        fs::write(folder.path().join(TEMPORARY_FILE_NAME), vec![0xAB; 4096]).expect("a leftover");

        write_store_list(folder.path(), &sample::<u64>()).expect("write the list");
        let read = read_store_list(folder.path()).expect("read the list");
        assert_eq!(read, Some(sample::<u64>()));
        let names: Vec<_> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .collect();
        assert_eq!(names, [FILE_NAME]);
    }

    #[test]
    fn a_folder_without_a_list_gives_none() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(read_store_list::<u64>(folder.path()).expect("read"), None);
        assert_eq!(
            read_store_list::<String>(folder.path()).expect("read"),
            None
        );
    }

    #[test]
    fn the_file_of_a_list_of_u64_keys_has_the_documented_bytes() {
        let list = StoreList::<u64> {
            buckets: vec![(
                BucketId(3),
                Interval::new(0x0102, 0x0A0B_0C0D).expect("low <= high"),
            )],
            open_starts: vec![0x0305, u64::MAX],
            next_bucket_id: 4,
            next_sequence: 9,
        };
        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLISTORE");
        expected.extend_from_slice(&[3, 0, 0, 0]);
        expected.push(1);
        expected.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x0D, 0x0C, 0x0B, 0x0A, 0, 0, 0, 0]);
        // Three open buckets, and so two starts.
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x05, 0x03, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0xFF; 8]);
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(encode(&list), expected);
        assert_eq!(decode(&expected), Ok(list));
    }

    #[test]
    fn the_file_of_a_list_of_text_keys_has_the_documented_bytes() {
        let text = |text: &str| text.to_string();
        let list = StoreList::<String> {
            buckets: vec![(
                BucketId(3),
                Interval::new(text(""), text("né")).expect("low <= high"),
            )],
            open_starts: vec![text("m")],
            next_bucket_id: 4,
            next_sequence: 9,
        };
        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLISTORE");
        expected.extend_from_slice(&[3, 0, 0, 0]);
        expected.push(4);
        expected.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        // The empty text, and a text of three bytes.
        expected.extend_from_slice(&[0, 0, 0, 0]);
        expected.extend_from_slice(&[3, 0, 0, 0, b'n', 0xC3, 0xA9]);
        // Two open buckets, and so one start.
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[1, 0, 0, 0, b'm']);
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(encode(&list), expected);
        assert_eq!(decode(&expected), Ok(list));
    }

    #[test]
    fn the_key_type_of_the_file_is_the_tag_of_the_key_type() {
        fn tag_written<K: Key>() -> u8 {
            encode(&sample::<K>())[12]
        }
        assert_eq!(tag_written::<u64>(), KeyType::U64.tag());
        assert_eq!(tag_written::<i64>(), KeyType::I64.tag());
        assert_eq!(tag_written::<FloatKey>(), KeyType::Float.tag());
        assert_eq!(tag_written::<String>(), KeyType::Text.tag());
    }

    #[test]
    fn a_damaged_list_is_a_checksum_mismatch() {
        let mut bytes = encode(&sample::<u64>());
        // A byte of the key range of the first bucket file.
        bytes[FIRST_BUCKET + 9] ^= 0xFF;
        assert_eq!(decode::<u64>(&bytes), Err(StoreListError::ChecksumMismatch));
        // A byte of the checksum itself.
        let mut bytes = encode(&sample::<u64>());
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        assert_eq!(decode::<u64>(&bytes), Err(StoreListError::ChecksumMismatch));
    }

    #[test]
    fn bytes_after_the_list_are_refused() {
        let mut bytes = encode(&sample::<u64>());
        bytes.push(0);
        assert_eq!(decode::<u64>(&bytes), Err(StoreListError::ChecksumMismatch));
    }

    #[test]
    fn an_unknown_version_is_refused_and_named() {
        for version in [0u32, 4, u32::MAX] {
            let mut bytes = encode(&sample::<u64>());
            bytes[8..12].copy_from_slice(&version.to_le_bytes());
            let bytes = with_checksum(bytes);
            assert_eq!(
                decode::<u64>(&bytes),
                Err(StoreListError::UnknownVersion(version))
            );
            // Whatever key type the list is read as.
            assert_eq!(
                decode::<String>(&bytes),
                Err(StoreListError::UnknownVersion(version))
            );
        }
        let error = StoreListError::UnknownVersion(4);
        assert!(error.to_string().contains("version 4"));
    }

    #[test]
    fn a_file_that_is_not_a_store_list_is_refused() {
        assert_eq!(
            decode::<u64>(b"PLIBUCKT, not a store list at all, but long enough to be one"),
            Err(StoreListError::BadMarker)
        );
        assert_eq!(decode::<u64>(b"x"), Err(StoreListError::BadMarker));
        assert_eq!(decode::<String>(b"x"), Err(StoreListError::BadMarker));
    }

    #[test]
    fn a_list_with_a_right_checksum_and_impossible_content_is_refused() {
        // Offsets: next bucket id at NUMBERS, next sequence number 8 after
        // it, the number of bucket files 16 after it, and the first bucket
        // file at FIRST_BUCKET: id, low key, high key.
        let read = |offset: usize, number: u64| decode::<u64>(&sample_with(offset, number));
        let invalid = Err(StoreListError::Invalid);
        assert_eq!(read(NUMBERS, 0), invalid, "next bucket id 0");
        assert_eq!(read(NUMBERS + 8, 0), invalid, "next sequence 0");
        assert_eq!(read(FIRST_BUCKET, 0), invalid, "bucket id 0");
        // The low key of the first bucket file above its high key of 20.
        assert_eq!(read(FIRST_BUCKET + 8, 21), invalid);
        // The ids 1, 2, 5 with the 2 made a 1: not ascending.
        assert_eq!(read(FIRST_BUCKET + 24, 1), invalid);
        // The last id not below the next bucket id of 6.
        assert_eq!(read(FIRST_BUCKET + 48, 6), invalid);
        // A number of bucket files that the file does not hold.
        assert_eq!(read(NUMBERS + 16, u64::MAX), Err(StoreListError::Truncated));
    }

    fn range(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    #[test]
    fn a_list_of_version_1_is_read_as_one_open_bucket_that_owns_every_key() {
        let bytes = version_1(4, 9, &[(1, 10, 20), (3, 5, 7)]);
        let expected = StoreList {
            buckets: vec![(BucketId(1), range(10, 20)), (BucketId(3), range(5, 7))],
            open_starts: Vec::new(),
            next_bucket_id: 4,
            next_sequence: 9,
        };
        assert_eq!(decode(&bytes), Ok(expected));

        // Version 1 still refuses what it refused before.
        let mut longer = version_1(4, 9, &[(1, 10, 20)]);
        longer.extend_from_slice(&[0; 8]);
        assert_eq!(
            decode::<u64>(&with_checksum(longer)),
            Err(StoreListError::ChecksumMismatch)
        );
        assert_eq!(
            decode::<u64>(&version_1(4, 9, &[(1, 20, 10)])),
            Err(StoreListError::Invalid)
        );
    }

    #[test]
    fn a_list_of_version_2_is_read_and_its_owned_ranges_become_starts() {
        // The bytes of version 2, one by one.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLISTORE");
        bytes.extend_from_slice(&[2, 0, 0, 0]);
        bytes.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0x0D, 0x0C, 0x0B, 0x0A, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0x04, 0x03, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0x05, 0x03, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[0xFF; 8]);
        let bytes = checksum_added(bytes);
        let expected = StoreList {
            buckets: vec![(BucketId(3), range(0x0102, 0x0A0B_0C0D))],
            open_starts: vec![0x0305],
            next_bucket_id: 4,
            next_sequence: 9,
        };
        assert_eq!(decode(&bytes), Ok(expected));

        // Three bucket files and three owned ranges, one of a single key.
        let max = u64::MAX;
        let buckets = [(1, 10, 20), (2, 0, max), (5, 7, 7)];
        let ranges = [(0, 99), (100, 100), (101, max)];
        let expected = StoreList {
            buckets: vec![
                (BucketId(1), range(10, 20)),
                (BucketId(2), range(0, max)),
                (BucketId(5), range(7, 7)),
            ],
            open_starts: vec![100, 101],
            next_bucket_id: 6,
            next_sequence: 1234,
        };
        assert_eq!(decode(&version_2(6, 1234, &buckets, &ranges)), Ok(expected));

        // The lowest and the highest start there can be, and no start.
        let starts_of = |ranges: &[(u64, u64)]| {
            decode::<u64>(&version_2(6, 1234, &buckets, ranges)).map(|list| list.open_starts)
        };
        assert_eq!(
            starts_of(&[(0, 0), (1, max - 1), (max, max)]),
            Ok(vec![1, max])
        );
        assert_eq!(starts_of(&[(0, max)]), Ok(Vec::new()));

        // Version 2 still refuses what it refused before.
        let good = version_2(6, 1234, &buckets, &ranges);
        for length in 0..good.len() {
            assert_eq!(
                decode::<u64>(&good[..length]),
                Err(StoreListError::Truncated),
                "length {length}"
            );
        }
        for position in 0..good.len() {
            let mut bytes = good.clone();
            bytes[position] ^= 0x10;
            assert!(decode::<u64>(&bytes).is_err(), "byte {position}");
        }
        assert_eq!(
            decode::<u64>(&version_2(6, 1234, &[(1, 20, 10)], &ranges)),
            Err(StoreListError::Invalid)
        );
    }

    #[test]
    fn owned_ranges_of_version_2_that_do_not_cover_every_key_once_are_refused() {
        let with_ranges = |ranges: &[(u64, u64)]| {
            decode::<u64>(&version_2(6, 1234, &[(1, 10, 20)], ranges)).map(|list| list.open_starts)
        };
        let max = u64::MAX;
        let invalid = Err(StoreListError::Invalid);
        assert_eq!(with_ranges(&[(0, 9), (10, max)]), Ok(vec![10]));
        assert_eq!(with_ranges(&[(0, max)]), Ok(Vec::new()));
        assert_eq!(with_ranges(&[]), invalid, "no open bucket");
        assert_eq!(with_ranges(&[(1, max)]), invalid, "key 0 has no owner");
        assert_eq!(with_ranges(&[(0, max - 1)]), invalid, "the highest key");
        assert_eq!(with_ranges(&[(0, 9), (11, max)]), invalid, "a gap");
        assert_eq!(with_ranges(&[(0, 9), (9, max)]), invalid, "an overlap");
        assert_eq!(with_ranges(&[(10, max), (0, 9)]), invalid, "the order");
        assert_eq!(with_ranges(&[(0, max), (0, max)]), invalid, "twice");
        assert_eq!(with_ranges(&[(0, 9), (10, 5), (6, max)]), invalid);
    }

    #[test]
    fn every_error_says_what_is_wrong_on_one_line() {
        for error in [
            StoreListError::BadMarker,
            StoreListError::UnknownVersion(7),
            StoreListError::Truncated,
            StoreListError::ChecksumMismatch,
            StoreListError::Invalid,
            StoreListError::WrongKeyType {
                file: KeyType::Text,
                expected: KeyType::U64,
            },
            StoreListError::UnknownKeyType(9),
            StoreListError::BadKey(KeyError::NotUtf8),
        ] {
            assert!(!error.to_string().is_empty());
            assert_eq!(error.to_string().lines().count(), 1);
        }
    }
}
