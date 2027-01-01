//! The store list: the state of a store at a save point, written to one
//! file.
//!
//! A save point of the store, [`Store::close`](crate::Store::close) for
//! example, writes the list into the store's folder as the file
//! `store-list`, and [`Store::open`](crate::Store::open) loads it. With the list a store knows its bucket files and their key
//! ranges without reading any of them, and it knows which part of the key
//! space each of its open buckets owned.
//!
//! # The file format, version 2
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLISTORE"
//! 4          the format version, u32: 2
//! 8          the next bucket id, u64: the id the next bucket file gets
//! 8          the next sequence number, u64: the one the next entry gets
//! 8          the number of bucket files, u64
//! ...        the bucket files, one after the other, in ascending order of id
//! 8          the number of open buckets, u64: at least 1
//! ...        the owned ranges, one after the other, in ascending order
//! 4          the checksum, u32: the CRC-32 of every byte before it
//! ```
//!
//! One bucket file:
//!
//! ```text
//! bytes      what
//! 8          the bucket id, u64; the file is named after it
//! 8          the lowest key in the bucket, u64
//! 8          the highest key in the bucket, u64
//! ```
//!
//! One owned range, the part of the key space one open bucket owns:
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
//! The checksum is the CRC-32 of the bucket file (polynomial `0xEDB88320`,
//! reflected). It is the last four bytes of the file.
//!
//! Bucket ids and sequence numbers start at 1, so both "next" numbers are at
//! least 1, and every bucket id in the list is below the next bucket id.
//!
//! # Version 1
//!
//! A list of version 1 has no number of open buckets and no owned ranges:
//! the checksum follows the bucket files. It was written by a store with one
//! open bucket, and it is read as a list with one owned range that covers
//! every key. Version 1 is read and never written.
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
use std::iter;
use std::path::Path;

use pli_engine::{crc32, BucketId, Interval};

/// The name of the list in the store's folder.
pub(crate) const FILE_NAME: &str = "store-list";

/// The name the list is written under before it gets its own.
pub(crate) const TEMPORARY_FILE_NAME: &str = "store-list.tmp";

/// The first bytes of every store list.
const MARKER: [u8; 8] = *b"PLISTORE";

/// The format version this code writes.
const VERSION: u32 = 2;

/// The format version before it, which this code still reads: a list with no
/// owned ranges.
const VERSION_WITHOUT_RANGES: u32 = 1;

/// The bytes before the bucket files: marker, version, next bucket id, next
/// sequence number and number of bucket files.
const HEADER_LEN: usize = MARKER.len() + 4 + 8 + 8 + 8;

/// The bytes of the checksum at the end.
const CHECKSUM_LEN: usize = 4;

/// The state of a store at a save point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreList {
    /// Every bucket file with its key range, in ascending order of id.
    pub(crate) buckets: Vec<(BucketId, Interval)>,
    /// The part of the key space each open bucket owns, in ascending order.
    /// The ranges do not overlap and together cover every key.
    pub(crate) open_ranges: Vec<Interval>,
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
    /// owned ranges that do not cover every key.
    Invalid,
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
        }
    }
}

impl std::error::Error for StoreListError {}

/// Writes the list into `folder`, in place of the list that may be there,
/// and forces it to disk.
///
/// The list is written under its temporary name and forced to disk, the file
/// is closed, and then it is renamed to its real name. The rename replaces
/// the list of an earlier close as a whole, and a file left under the
/// temporary name by a write that did not finish is replaced too. Forcing
/// the folder to disk, which makes the rename safe, is left to the caller.
pub(crate) fn write_store_list(folder: &Path, list: &StoreList) -> io::Result<()> {
    let temporary = folder.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary)?;
    file.write_all(&encode(list))?;
    file.sync_all()?;
    // The file is closed before it is renamed: Windows does not rename a
    // file that is open.
    drop(file);
    fs::rename(temporary, folder.join(FILE_NAME))
}

/// Reads the list in `folder`. Returns `None` when the folder has no list.
pub(crate) fn read_store_list(folder: &Path) -> Result<Option<StoreList>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(decode(&bytes)?))
}

/// The bytes of the file of this list.
fn encode(list: &StoreList) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&list.next_bucket_id.to_le_bytes());
    bytes.extend_from_slice(&list.next_sequence.to_le_bytes());
    bytes.extend_from_slice(&(list.buckets.len() as u64).to_le_bytes());
    for (id, interval) in &list.buckets {
        bytes.extend_from_slice(&id.0.to_le_bytes());
        bytes.extend_from_slice(&interval.low().to_le_bytes());
        bytes.extend_from_slice(&interval.high().to_le_bytes());
    }
    bytes.extend_from_slice(&(list.open_ranges.len() as u64).to_le_bytes());
    for range in &list.open_ranges {
        bytes.extend_from_slice(&range.low().to_le_bytes());
        bytes.extend_from_slice(&range.high().to_le_bytes());
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The owned ranges of open buckets with these starts, as the list holds
/// them: the first range starts at 0, every other at its start, each ends
/// one below the start of the next, and the last ends at the highest key.
///
/// The starts are those of the store's open buckets: in ascending order,
/// no two equal, and none of them 0, because a start is above a key of the
/// store.
pub(crate) fn ranges_of_starts(starts: &[u64]) -> Vec<Interval> {
    let lows = iter::once(0).chain(starts.iter().copied());
    let highs = starts.iter().map(|start| start - 1).chain([u64::MAX]);
    lows.zip(highs)
        .map(|(low, high)| Interval::new(low, high).expect("the starts are in ascending order"))
        .collect()
}

/// The starts of open buckets with these owned ranges, which are the
/// ranges of a list: the low end of every range but the first.
pub(crate) fn starts_of_ranges(ranges: &[Interval]) -> Vec<u64> {
    ranges.iter().skip(1).map(|range| *range.low()).collect()
}

/// The list in the bytes of its file.
fn decode(bytes: &[u8]) -> Result<StoreList, StoreListError> {
    let marker_read = &bytes[..bytes.len().min(MARKER.len())];
    if !MARKER.starts_with(marker_read) {
        return Err(StoreListError::BadMarker);
    }
    let mut rest = Reader(bytes);
    rest.take(MARKER.len())?;
    let version = rest.u32()?;
    if version != VERSION && version != VERSION_WITHOUT_RANGES {
        return Err(StoreListError::UnknownVersion(version));
    }
    if bytes.len() < HEADER_LEN + CHECKSUM_LEN {
        return Err(StoreListError::Truncated);
    }

    // The checksum is the last four bytes. Everything before it is content.
    let (content, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let checksum = Reader(checksum).u32()?;

    // The content is walked before the checksum is judged, so that a file
    // that ends too early is reported as cut short.
    let mut rest = Reader(&content[MARKER.len() + 4..]);
    let next_bucket_id = rest.u64()?;
    let next_sequence = rest.u64()?;
    let count = rest.u64()?;
    let mut read: Vec<(u64, u64, u64)> = Vec::new();
    for _ in 0..count {
        read.push((rest.u64()?, rest.u64()?, rest.u64()?));
    }
    // A list of version 1 has one open bucket, which owns every key.
    let mut ranges_read: Vec<(u64, u64)> = vec![(0, u64::MAX)];
    if version != VERSION_WITHOUT_RANGES {
        ranges_read.clear();
        for _ in 0..rest.u64()? {
            ranges_read.push((rest.u64()?, rest.u64()?));
        }
    }
    if !rest.0.is_empty() || crc32(content) != checksum {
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
    // The owned ranges cover every key, one after the other.
    let mut open_ranges = Vec::with_capacity(ranges_read.len());
    let mut next_low = Some(0);
    for (low, high) in ranges_read {
        if next_low != Some(low) {
            return Err(StoreListError::Invalid);
        }
        open_ranges.push(Interval::new(low, high).ok_or(StoreListError::Invalid)?);
        next_low = high.checked_add(1);
    }
    if open_ranges.is_empty() || next_low.is_some() {
        return Err(StoreListError::Invalid);
    }
    Ok(StoreList {
        buckets,
        open_ranges,
        next_bucket_id,
        next_sequence,
    })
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

    fn u32(&mut self) -> Result<u32, StoreListError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, StoreListError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    fn sample() -> StoreList {
        StoreList {
            buckets: vec![
                (BucketId(1), interval(10, 20)),
                (BucketId(2), interval(0, u64::MAX)),
                (BucketId(5), interval(7, 7)),
            ],
            open_ranges: vec![interval(0, 99), interval(100, 100), interval(101, u64::MAX)],
            next_bucket_id: 6,
            next_sequence: 1234,
        }
    }

    /// The bytes with the checksum at their end set to match the content.
    fn with_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
        let content = bytes.len() - CHECKSUM_LEN;
        let checksum = crc32(&bytes[..content]);
        bytes[content..].copy_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// The bytes of the sample with the eight bytes at `offset` replaced by
    /// `number`, and a checksum that matches.
    fn sample_with(offset: usize, number: u64) -> Vec<u8> {
        let mut bytes = encode(&sample());
        bytes[offset..offset + 8].copy_from_slice(&number.to_le_bytes());
        with_checksum(bytes)
    }

    #[test]
    fn a_list_is_encoded_and_decoded_back() {
        assert_eq!(decode(&encode(&sample())), Ok(sample()));
    }

    #[test]
    fn the_list_of_a_store_with_no_bucket_file_is_decoded_back() {
        let list = StoreList {
            buckets: Vec::new(),
            open_ranges: vec![interval(0, u64::MAX)],
            next_bucket_id: 1,
            next_sequence: 1,
        };
        assert_eq!(decode(&encode(&list)), Ok(list));
    }

    #[test]
    fn a_list_is_written_to_the_folder_and_read_back() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        write_store_list(folder.path(), &sample()).expect("write the list");
        let read = read_store_list(folder.path()).expect("read the list");
        assert_eq!(read, Some(sample()));
    }

    #[test]
    fn writing_a_list_replaces_the_list_before_it_and_leaves_one_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut list = sample();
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

        write_store_list(folder.path(), &sample()).expect("write the list");
        let read = read_store_list(folder.path()).expect("read the list");
        assert_eq!(read, Some(sample()));
        let names: Vec<_> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .collect();
        assert_eq!(names, [FILE_NAME]);
    }

    #[test]
    fn a_folder_without_a_list_gives_none() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(read_store_list(folder.path()).expect("read"), None);
    }

    #[test]
    fn the_file_has_the_documented_bytes() {
        let list = StoreList {
            buckets: vec![(BucketId(3), interval(0x0102, 0x0A0B_0C0D))],
            open_ranges: vec![interval(0, 0x0304), interval(0x0305, u64::MAX)],
            next_bucket_id: 4,
            next_sequence: 9,
        };
        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLISTORE");
        expected.extend_from_slice(&[2, 0, 0, 0]);
        expected.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x0D, 0x0C, 0x0B, 0x0A, 0, 0, 0, 0]);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x04, 0x03, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x05, 0x03, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0xFF; 8]);
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(encode(&list), expected);
    }

    #[test]
    fn a_change_of_any_one_byte_is_refused() {
        let good = encode(&sample());
        for position in 0..good.len() {
            let mut bytes = good.clone();
            bytes[position] ^= 0x10;
            assert!(decode(&bytes).is_err(), "byte {position}");
        }
    }

    #[test]
    fn a_damaged_list_is_a_checksum_mismatch() {
        let mut bytes = encode(&sample());
        // A byte of the key range of the first bucket file.
        bytes[HEADER_LEN + 9] ^= 0xFF;
        assert_eq!(decode(&bytes), Err(StoreListError::ChecksumMismatch));
        // A byte of the checksum itself.
        let mut bytes = encode(&sample());
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        assert_eq!(decode(&bytes), Err(StoreListError::ChecksumMismatch));
    }

    #[test]
    fn a_list_cut_short_at_any_length_is_refused() {
        let good = encode(&sample());
        for length in 0..good.len() {
            assert!(decode(&good[..length]).is_err(), "length {length}");
        }
        // Cut inside the marker, the header, the bucket files, the checksum.
        for length in [0, 3, 8, 20, HEADER_LEN, good.len() - 30, good.len() - 1] {
            assert_eq!(
                decode(&good[..length]),
                Err(StoreListError::Truncated),
                "length {length}"
            );
        }
    }

    #[test]
    fn bytes_after_the_list_are_refused() {
        let mut bytes = encode(&sample());
        bytes.push(0);
        assert_eq!(decode(&bytes), Err(StoreListError::ChecksumMismatch));
    }

    #[test]
    fn an_unknown_version_is_refused_and_named() {
        for version in [0u32, 3, u32::MAX] {
            let mut bytes = encode(&sample());
            bytes[8..12].copy_from_slice(&version.to_le_bytes());
            let bytes = with_checksum(bytes);
            assert_eq!(decode(&bytes), Err(StoreListError::UnknownVersion(version)));
        }
        let error = StoreListError::UnknownVersion(3);
        assert!(error.to_string().contains("version 3"));
    }

    #[test]
    fn a_file_that_is_not_a_store_list_is_refused() {
        assert_eq!(
            decode(b"PLIBUCKT, not a store list at all, but long enough to be one"),
            Err(StoreListError::BadMarker)
        );
        assert_eq!(decode(b"x"), Err(StoreListError::BadMarker));
    }

    #[test]
    fn a_list_with_a_right_checksum_and_impossible_content_is_refused() {
        // Offsets: next bucket id at 12, next sequence number at 20, and the
        // first bucket file at HEADER_LEN: id, low key, high key.
        let invalid = Err(StoreListError::Invalid);
        assert_eq!(decode(&sample_with(12, 0)), invalid, "next bucket id 0");
        assert_eq!(decode(&sample_with(20, 0)), invalid, "next sequence 0");
        assert_eq!(decode(&sample_with(HEADER_LEN, 0)), invalid, "bucket id 0");
        // The low key of the first bucket file above its high key of 20.
        assert_eq!(decode(&sample_with(HEADER_LEN + 8, 21)), invalid);
        // The ids 1, 2, 5 with the 2 made a 1: not ascending.
        assert_eq!(decode(&sample_with(HEADER_LEN + 24, 1)), invalid);
        // The last id not below the next bucket id of 6.
        assert_eq!(decode(&sample_with(HEADER_LEN + 48, 6)), invalid);
        // A number of bucket files that the file does not hold.
        assert_eq!(
            decode(&sample_with(28, u64::MAX)),
            Err(StoreListError::Truncated)
        );
    }

    #[test]
    fn owned_ranges_are_worked_out_from_starts_and_turned_into_starts() {
        let max = u64::MAX;
        assert_eq!(ranges_of_starts(&[]), [interval(0, max)]);
        assert_eq!(starts_of_ranges(&[interval(0, max)]), [0u64; 0]);

        let ranges = [interval(0, 99), interval(100, 100), interval(101, max)];
        assert_eq!(ranges_of_starts(&[100, 101]), ranges);
        assert_eq!(starts_of_ranges(&ranges), [100, 101]);

        // The lowest and the highest start there can be.
        let ranges = [interval(0, 0), interval(1, max - 1), interval(max, max)];
        assert_eq!(ranges_of_starts(&[1, max]), ranges);
        assert_eq!(starts_of_ranges(&ranges), [1, max]);
    }

    /// The bytes of a list of version 1 with these bucket files: the format
    /// before the owned ranges were added.
    fn version_1(next_bucket_id: u64, next_sequence: u64, buckets: &[(u64, u64, u64)]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLISTORE");
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&next_bucket_id.to_le_bytes());
        bytes.extend_from_slice(&next_sequence.to_le_bytes());
        bytes.extend_from_slice(&(buckets.len() as u64).to_le_bytes());
        for &(id, low, high) in buckets {
            bytes.extend_from_slice(&id.to_le_bytes());
            bytes.extend_from_slice(&low.to_le_bytes());
            bytes.extend_from_slice(&high.to_le_bytes());
        }
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    #[test]
    fn a_list_of_version_1_is_read_as_one_open_bucket_that_owns_every_key() {
        let bytes = version_1(4, 9, &[(1, 10, 20), (3, 5, 7)]);
        let expected = StoreList {
            buckets: vec![
                (BucketId(1), interval(10, 20)),
                (BucketId(3), interval(5, 7)),
            ],
            open_ranges: vec![interval(0, u64::MAX)],
            next_bucket_id: 4,
            next_sequence: 9,
        };
        assert_eq!(decode(&bytes), Ok(expected));

        // Version 1 still refuses what it refused before.
        let mut longer = version_1(4, 9, &[(1, 10, 20)]);
        longer.extend_from_slice(&[0; 8]);
        assert_eq!(
            decode(&with_checksum(longer)),
            Err(StoreListError::ChecksumMismatch)
        );
        assert_eq!(
            decode(&version_1(4, 9, &[(1, 20, 10)])),
            Err(StoreListError::Invalid)
        );
    }

    #[test]
    fn owned_ranges_that_do_not_cover_every_key_once_are_refused() {
        let with_ranges = |ranges: &[(u64, u64)]| {
            // The ranges are written as they are, valid or not.
            let mut bytes = encode(&StoreList {
                open_ranges: Vec::new(),
                ..sample()
            });
            bytes.truncate(bytes.len() - 8 - CHECKSUM_LEN);
            bytes.extend_from_slice(&(ranges.len() as u64).to_le_bytes());
            for &(low, high) in ranges {
                bytes.extend_from_slice(&low.to_le_bytes());
                bytes.extend_from_slice(&high.to_le_bytes());
            }
            bytes.extend_from_slice(&[0; CHECKSUM_LEN]);
            decode(&with_checksum(bytes)).map(|list| list.open_ranges)
        };
        let max = u64::MAX;
        let invalid = Err(StoreListError::Invalid);
        assert_eq!(
            with_ranges(&[(0, 9), (10, max)]),
            Ok(vec![interval(0, 9), interval(10, max)])
        );
        assert_eq!(with_ranges(&[(0, max)]), Ok(vec![interval(0, max)]));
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
    fn every_error_says_what_is_wrong() {
        for error in [
            StoreListError::BadMarker,
            StoreListError::UnknownVersion(7),
            StoreListError::Truncated,
            StoreListError::ChecksumMismatch,
            StoreListError::Invalid,
        ] {
            assert!(!error.to_string().is_empty());
        }
    }
}
