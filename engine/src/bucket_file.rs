//! The bucket file: one bucket written to disk, and read back.
//!
//! A bucket file is written once and never changed. [`write_bucket_file`]
//! refuses to write over a file that is already there.
//!
//! # The names
//!
//! The caller chooses the name of a bucket file. While the file is written
//! it has a temporary name in the same folder: its name with `.tmp` at the
//! end, so the file `bucket-000001` is written as `bucket-000001.tmp`. When
//! the file is complete it is closed and renamed to its real name. A crash
//! or a failure on the way can leave a file under the temporary name, and
//! never a half-written file under the real name. A later write of the same
//! file replaces what was left.
//!
//! The format has two versions. New files are written as version 2. A
//! version 1 file is still read.
//!
//! # The file format, version 2
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLIBUCKT"
//! 4          the format version, u32: 2
//! 8          the number of entries, u64
//! ...        the entries, one after the other, in arrival order
//! 4          the checksum, u32: the CRC-32 of every byte before it
//! ```
//!
//! One entry that is a put:
//!
//! ```text
//! bytes      what
//! 8          the key, u64
//! 8          the sequence number, u64
//! 1          the kind of the entry, u8: 0, a put
//! 8          the length of the value in bytes, u64
//! length     the value
//! ```
//!
//! One entry that is a delete. It has no value, and no length of one:
//!
//! ```text
//! bytes      what
//! 8          the key, u64
//! 8          the sequence number, u64
//! 1          the kind of the entry, u8: 1, a delete
//! ```
//!
//! A file with any other kind in an entry is refused.
//!
//! # The file format, version 1
//!
//! Version 1 is the format from before a key could be deleted. It differs
//! from version 2 in two things: the format version in the file is 1, and an
//! entry has no kind. Every entry is a put:
//!
//! ```text
//! bytes      what
//! 8          the key, u64
//! 8          the sequence number, u64
//! 8          the length of the value in bytes, u64
//! length     the value
//! ```
//!
//! # Both versions
//!
//! The checksum is the CRC-32 of zip and PNG (polynomial `0xEDB88320`,
//! reflected). It is the last four bytes of the file.
//!
//! The capacity of the bucket is not in the file. A bucket that is read back
//! has the number of its entries as its capacity, so it is full.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::bucket::Bucket;

/// The first bytes of every bucket file.
const MARKER: [u8; 8] = *b"PLIBUCKT";

/// The format version this code writes.
const VERSION: u32 = 2;

/// The format version from before entries had a kind. It is still read.
const VERSION_1: u32 = 1;

/// The kind of an entry that is a put, in a version 2 file.
const KIND_PUT: u8 = 0;

/// The kind of an entry that is a delete, in a version 2 file.
const KIND_DELETE: u8 = 1;

/// What follows the name of a bucket file in its temporary name: the file
/// `bucket` is written as `bucket.tmp` and then renamed.
pub const BUCKET_FILE_TEMPORARY_SUFFIX: &str = ".tmp";

/// The bytes before the entries: marker, version and number of entries.
const HEADER_LEN: usize = MARKER.len() + 4 + 8;

/// The bytes of the checksum at the end.
const CHECKSUM_LEN: usize = 4;

/// Why a bucket file could not be read.
#[derive(Debug)]
pub enum BucketFileError {
    /// The file cannot be read: it is missing, for example.
    Io(io::Error),
    /// The file does not start with the marker, so it is not a bucket file.
    BadMarker,
    /// The file has a format version this code does not know.
    UnknownVersion(u32),
    /// The file is cut short: it ends before its content does.
    Truncated,
    /// An entry of the file has a kind that is neither put nor delete.
    UnknownEntryKind(u8),
    /// The checksum does not match the content: the file is damaged.
    ChecksumMismatch,
}

impl fmt::Display for BucketFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BucketFileError::Io(error) => write!(f, "the bucket file cannot be read: {error}"),
            BucketFileError::BadMarker => write!(f, "the file is not a bucket file"),
            BucketFileError::UnknownVersion(version) => {
                write!(f, "the bucket file has the unknown version {version}")
            }
            BucketFileError::Truncated => write!(f, "the bucket file is cut short"),
            BucketFileError::UnknownEntryKind(kind) => {
                write!(f, "the bucket file has an entry of the unknown kind {kind}")
            }
            BucketFileError::ChecksumMismatch => {
                write!(f, "the checksum of the bucket file does not match")
            }
        }
    }
}

impl std::error::Error for BucketFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BucketFileError::Io(error) => Some(error),
            _ => None,
        }
    }
}

/// Writes the bucket to a new file at `path`.
///
/// The file is written under its temporary name, the name with
/// [`BUCKET_FILE_TEMPORARY_SUFFIX`] at its end, in the same folder. When it
/// is complete it is closed and renamed to `path`. So `path` never names a
/// half-written file, and a failure on the way leaves no file at `path`. A
/// file left under the temporary name by an earlier write that did not
/// finish is replaced.
///
/// It fails when a file is already at `path`, because a bucket file is never
/// changed, and when the file cannot be written.
///
/// The file is not forced to disk. The caller does that when it needs it.
pub fn write_bucket_file(path: impl AsRef<Path>, bucket: &Bucket) -> io::Result<()> {
    let path = path.as_ref();
    if path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a file with the name of the bucket file is already there",
        ));
    }
    let temporary = temporary_path(path);
    // The file is closed when `fs::write` returns, before it is renamed:
    // Windows does not rename a file that is open.
    let written = fs::write(&temporary, encode(bucket)).and_then(|()| fs::rename(&temporary, path));
    if written.is_err() {
        // Nothing useful is under the temporary name now. Removing it is
        // only tidying up, so an error of it does not hide the first one.
        let _ = fs::remove_file(&temporary);
    }
    written
}

/// The temporary name of the bucket file at `path`: the same name with
/// [`BUCKET_FILE_TEMPORARY_SUFFIX`] at its end, in the same folder.
fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(BUCKET_FILE_TEMPORARY_SUFFIX);
    PathBuf::from(name)
}

/// Reads the bucket file at `path` and returns its bucket.
///
/// The bucket has the entries that were written, in the same order, and the
/// number of them as its capacity. In a version 1 file every entry is a put.
/// A file that is damaged in any way is an error, never a bucket with wrong
/// data.
pub fn read_bucket_file(path: impl AsRef<Path>) -> Result<Bucket, BucketFileError> {
    let bytes = fs::read(path).map_err(BucketFileError::Io)?;
    decode(&bytes)
}

/// The bytes of the bucket file of this bucket, in version 2.
fn encode(bucket: &Bucket) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&(bucket.len() as u64).to_le_bytes());
    for entry in bucket.entries() {
        bytes.extend_from_slice(&entry.key().to_le_bytes());
        bytes.extend_from_slice(&entry.sequence().to_le_bytes());
        match entry.value() {
            Some(value) => {
                bytes.push(KIND_PUT);
                bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
                bytes.extend_from_slice(value);
            }
            None => bytes.push(KIND_DELETE),
        }
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The bucket in the bytes of a bucket file.
fn decode(bytes: &[u8]) -> Result<Bucket, BucketFileError> {
    let marker_read = &bytes[..bytes.len().min(MARKER.len())];
    if !MARKER.starts_with(marker_read) {
        return Err(BucketFileError::BadMarker);
    }
    let mut rest = Reader(bytes);
    rest.take(MARKER.len())?;
    let version = rest.u32()?;
    if version != VERSION && version != VERSION_1 {
        return Err(BucketFileError::UnknownVersion(version));
    }
    if bytes.len() < HEADER_LEN + CHECKSUM_LEN {
        return Err(BucketFileError::Truncated);
    }

    // The checksum is the last four bytes. Everything before it is content.
    let (content, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let mut checksum = Reader(checksum);
    let checksum = checksum.u32()?;

    // The content is walked before the checksum is judged, so that a file
    // that ends too early is reported as cut short.
    let mut rest = Reader(&content[MARKER.len() + 4..]);
    let count = rest.u64()?;
    let capacity = usize::try_from(count).map_err(|_| BucketFileError::Truncated)?;
    let mut bucket = Bucket::new(capacity);
    for _ in 0..count {
        let key = rest.u64()?;
        let sequence = rest.u64()?;
        // A version 1 entry has no kind: it is a put.
        let kind = if version == VERSION_1 {
            KIND_PUT
        } else {
            rest.u8()?
        };
        match kind {
            KIND_PUT => {
                let length =
                    usize::try_from(rest.u64()?).map_err(|_| BucketFileError::Truncated)?;
                let value = rest.take(length)?;
                bucket.insert(key, sequence, value)
            }
            KIND_DELETE => bucket.delete(key, sequence),
            // The entries cannot be walked any further. A damaged file is
            // reported as damaged, a whole one by the kind it holds.
            unknown if crc32(content) == checksum => {
                return Err(BucketFileError::UnknownEntryKind(unknown));
            }
            _ => return Err(BucketFileError::ChecksumMismatch),
        }
        .expect("the capacity is the number of entries");
    }
    if !rest.0.is_empty() || crc32(content) != checksum {
        return Err(BucketFileError::ChecksumMismatch);
    }
    Ok(bucket)
}

/// The bytes not read yet.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// The next `length` bytes, or `Truncated` when fewer are left.
    fn take(&mut self, length: usize) -> Result<&'a [u8], BucketFileError> {
        if self.0.len() < length {
            return Err(BucketFileError::Truncated);
        }
        let (taken, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, BucketFileError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, BucketFileError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, BucketFileError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }
}

/// The CRC-32 of zip and PNG: polynomial `0xEDB88320`, reflected.
///
/// It is the checksum of the bucket file. It is public so that the stores
/// use the same one for the files they write themselves.
///
/// It takes 8 bytes of its input in one step, with the 8 tables of
/// `CRC32_TABLES`, and the bytes that are left at the end, fewer than 8,
/// one at a time with the first table. The value is the one that working
/// through the input one bit at a time gives.
pub fn crc32(bytes: &[u8]) -> u32 {
    let tables: &[[u32; 256]; 8] = &CRC32_TABLES;
    let mut crc = u32::MAX;
    let (steps, left) = bytes.as_chunks::<8>();
    for step in steps {
        let low = crc ^ u32::from_le_bytes([step[0], step[1], step[2], step[3]]);
        let high = u32::from_le_bytes([step[4], step[5], step[6], step[7]]);
        crc = tables[7][(low & 0xFF) as usize]
            ^ tables[6][((low >> 8) & 0xFF) as usize]
            ^ tables[5][((low >> 16) & 0xFF) as usize]
            ^ tables[4][(low >> 24) as usize]
            ^ tables[3][(high & 0xFF) as usize]
            ^ tables[2][((high >> 8) & 0xFF) as usize]
            ^ tables[1][((high >> 16) & 0xFF) as usize]
            ^ tables[0][(high >> 24) as usize];
    }
    for &byte in left {
        crc = (crc >> 8) ^ tables[0][((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    !crc
}

/// The polynomial of the CRC-32, reflected.
const CRC32_POLYNOMIAL: u32 = 0xEDB8_8320;

/// The 8 tables of [`crc32`], worked out by the compiler from the
/// polynomial.
///
/// `CRC32_TABLES[0][b]` is the CRC register after the one byte `b` has gone
/// through it, bit by bit. `CRC32_TABLES[t][b]` is the register after the
/// byte `b` and then `t` bytes of zero. With them [`crc32`] takes 8 bytes of
/// its input in one step: each of the 8 bytes is looked up in the table for
/// the number of bytes that follow it in the step.
const CRC32_TABLES: [[u32; 256]; 8] = crc32_tables();

/// Works the tables out. The compiler runs this, for [`CRC32_TABLES`]; it
/// does not run when the program runs.
const fn crc32_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ CRC32_POLYNOMIAL
            } else {
                crc >> 1
            };
            bit += 1;
        }
        tables[0][byte] = crc;
        byte += 1;
    }
    let mut table = 1;
    while table < 8 {
        let mut byte = 0;
        while byte < 256 {
            let before = tables[table - 1][byte];
            tables[table][byte] = (before >> 8) ^ tables[0][(before & 0xFF) as usize];
            byte += 1;
        }
        table += 1;
    }
    tables
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interval::Interval;

    fn bucket_of(entries: &[(u64, u64, &[u8])]) -> Bucket {
        let mut bucket = Bucket::new(entries.len());
        for &(key, sequence, value) in entries {
            bucket.insert(key, sequence, value).expect("room");
        }
        bucket
    }

    fn sample() -> Bucket {
        bucket_of(&[
            (30, 1, b"thirty"),
            (10, 2, b""),
            (30, 3, b"thirty, newer"),
            (u64::MAX, u64::MAX, &[0, 255, 7]),
        ])
    }

    /// A bucket with puts and deletes: key 10 is deleted and put again, key
    /// 30 is put and deleted, key 50 is only deleted.
    fn sample_with_deletes() -> Bucket {
        let mut bucket = Bucket::new(6);
        bucket.insert(10, 1, b"ten").expect("room");
        bucket.insert(30, 2, b"thirty").expect("room");
        bucket.delete(10, 3).expect("room");
        bucket.delete(50, 4).expect("room");
        bucket.insert(10, 5, b"").expect("room");
        bucket.delete(30, 6).expect("room");
        bucket
    }

    /// The bytes of a file with this version and these entry bytes, with a
    /// checksum that matches.
    fn file_of(version: u32, count: u64, entries: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"PLIBUCKT");
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
        bytes.extend_from_slice(entries);
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// Writes the bucket into a temporary folder and reads it back.
    fn round_trip(bucket: &Bucket) -> Bucket {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        write_bucket_file(&path, bucket).expect("the file is written");
        read_bucket_file(&path).expect("the file is read")
    }

    /// The CRC-32 as it was computed before the tables: one bit at a time.
    /// The tests compare [`crc32`] with it.
    fn crc32_bit_by_bit(bytes: &[u8]) -> u32 {
        let mut crc = u32::MAX;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    /// `length` bytes from a fixed seed: the same bytes in every run.
    fn seeded_bytes(seed: u64, length: usize) -> Vec<u8> {
        let mut state = seed;
        (0..length)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 56) as u8
            })
            .collect()
    }

    #[test]
    fn crc32_gives_the_known_check_values() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(
            crc32(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
    }

    #[test]
    fn crc32_of_the_empty_input_is_the_one_computed_bit_by_bit() {
        assert_eq!(crc32(&[]), crc32_bit_by_bit(&[]));
    }

    #[test]
    fn crc32_of_every_length_up_to_64_is_the_one_computed_bit_by_bit() {
        // Shorter than one step of 8 bytes, whole steps, and every count of
        // bytes left at the end.
        let bytes = seeded_bytes(1, 64);
        for length in 1..=64 {
            let input = &bytes[..length];
            assert_eq!(crc32(input), crc32_bit_by_bit(input), "length {length}");
        }
    }

    #[test]
    fn crc32_of_slices_at_the_first_8_positions_is_the_one_computed_bit_by_bit() {
        let bytes = seeded_bytes(2, 200);
        for start in 0..8 {
            let input = &bytes[start..];
            assert_eq!(crc32(input), crc32_bit_by_bit(input), "start {start}");
        }
    }

    #[test]
    fn crc32_of_100_000_bytes_is_the_one_computed_bit_by_bit() {
        let bytes = seeded_bytes(3, 100_000);
        assert_eq!(crc32(&bytes), crc32_bit_by_bit(&bytes));
    }

    #[test]
    fn crc32_of_equal_bytes_is_the_one_computed_bit_by_bit() {
        for byte in [0x00, 0xFF] {
            for length in [1, 7, 8, 9, 64, 1_000, 4_099] {
                let input = vec![byte; length];
                assert_eq!(
                    crc32(&input),
                    crc32_bit_by_bit(&input),
                    "{length} bytes of {byte:#04X}"
                );
            }
        }
    }

    #[test]
    fn an_empty_bucket_makes_the_round_trip() {
        let read = round_trip(&Bucket::new(8));
        assert!(read.is_empty());
        assert!(read.entries().is_empty());
        assert_eq!(read.interval(), None);
    }

    #[test]
    fn a_bucket_with_empty_values_makes_the_round_trip() {
        let bucket = bucket_of(&[(5, 1, b""), (1, 2, b""), (5, 3, b"")]);
        let read = round_trip(&bucket);
        assert_eq!(read.entries(), bucket.entries());
        let newest = read.get(&5).expect("an entry");
        assert_eq!((newest.value(), newest.sequence()), (Some(&b""[..]), 3));
    }

    #[test]
    fn a_bucket_with_a_large_value_makes_the_round_trip() {
        let large: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        let bucket = bucket_of(&[(1, 1, b"small"), (2, 2, &large), (3, 3, b"after")]);
        let read = round_trip(&bucket);
        assert_eq!(read.entries(), bucket.entries());
        assert_eq!(read.entries()[1].value(), Some(&large[..]));
    }

    #[test]
    fn the_bucket_read_back_has_the_same_entries_in_the_same_order() {
        let bucket = sample();
        let read = round_trip(&bucket);
        let entries: Vec<(u64, u64, Option<&[u8]>)> = read
            .entries()
            .iter()
            .map(|entry| (*entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (30, 1, Some(&b"thirty"[..])),
                (10, 2, Some(&b""[..])),
                (30, 3, Some(&b"thirty, newer"[..])),
                (u64::MAX, u64::MAX, Some(&[0, 255, 7][..])),
            ]
        );
        assert_eq!(read.interval(), bucket.interval());
        assert_eq!(read.capacity(), 4);
        assert!(read.is_full());
    }

    #[test]
    fn a_bucket_with_delete_entries_makes_the_round_trip() {
        let bucket = sample_with_deletes();
        let read = round_trip(&bucket);
        assert_eq!(read.entries(), bucket.entries());
        let entries: Vec<(u64, u64, Option<&[u8]>)> = read
            .entries()
            .iter()
            .map(|entry| (*entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (10, 1, Some(&b"ten"[..])),
                (30, 2, Some(&b"thirty"[..])),
                (10, 3, None),
                (50, 4, None),
                (10, 5, Some(&b""[..])),
                (30, 6, None),
            ]
        );
        assert_eq!(read.interval(), bucket.interval());
        assert_eq!(read.capacity(), 6);
        // The three cases of `get`: a put, a delete, no entry.
        assert_eq!(read.get(&10).expect("an entry").value(), Some(&b""[..]));
        assert!(read.get(&30).expect("an entry").is_delete());
        assert!(read.get(&50).expect("an entry").is_delete());
        assert_eq!(read.get(&20), None);
    }

    #[test]
    fn a_bucket_of_delete_entries_only_makes_the_round_trip() {
        let mut bucket = Bucket::new(2);
        bucket.delete(7, 1).expect("room");
        bucket.delete(3, 2).expect("room");
        let read = round_trip(&bucket);
        assert_eq!(read.entries(), bucket.entries());
        assert_eq!(read.interval(), bucket.interval());
    }

    #[test]
    fn the_file_has_the_documented_bytes() {
        let mut bucket = Bucket::new(2);
        bucket.insert(0x0102, 0x0304, b"ab").expect("room");
        bucket.delete(0x0506, 0x0708).expect("room");
        let bytes = encode(&bucket);
        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLIBUCKT");
        expected.extend_from_slice(&[2, 0, 0, 0]);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        // A put: key, sequence number, kind 0, length, value.
        expected.extend_from_slice(&[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x04, 0x03, 0, 0, 0, 0, 0, 0]);
        expected.push(0);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(b"ab");
        // A delete: key, sequence number, kind 1.
        expected.extend_from_slice(&[0x06, 0x05, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x08, 0x07, 0, 0, 0, 0, 0, 0]);
        expected.push(1);
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(bytes, expected);
    }

    #[test]
    fn a_version_1_file_is_read_with_every_entry_a_put() {
        // A whole version 1 file, byte for byte: two entries with no kind.
        #[rustfmt::skip]
        let mut bytes: Vec<u8> = vec![
            // The marker, "PLIBUCKT".
            0x50, 0x4C, 0x49, 0x42, 0x55, 0x43, 0x4B, 0x54,
            // The format version: 1.
            1, 0, 0, 0,
            // The number of entries: 2.
            2, 0, 0, 0, 0, 0, 0, 0,
            // Key 0x0102, sequence number 0x0304, length 2, the value "ab".
            0x02, 0x01, 0, 0, 0, 0, 0, 0,
            0x04, 0x03, 0, 0, 0, 0, 0, 0,
            2, 0, 0, 0, 0, 0, 0, 0,
            0x61, 0x62,
            // Key 1, sequence number 9, length 0: an empty value. In version
            // 2 the byte after the sequence number would be the kind, and 0
            // there with these bytes after it would not be this entry.
            1, 0, 0, 0, 0, 0, 0, 0,
            9, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());

        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        fs::write(&path, &bytes).expect("the file is written");
        let read = read_bucket_file(&path).expect("a version 1 file is read");

        let entries: Vec<(u64, u64, Option<&[u8]>)> = read
            .entries()
            .iter()
            .map(|entry| (*entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [(0x0102, 0x0304, Some(&b"ab"[..])), (1, 9, Some(&b""[..]))]
        );
        assert!(read.entries().iter().all(|entry| !entry.is_delete()));
        assert_eq!(read.capacity(), 2);
        assert_eq!(read.interval(), Interval::new(1, 0x0102));
    }

    #[test]
    fn a_damaged_or_cut_version_1_file_is_refused() {
        let mut entry = Vec::new();
        entry.extend_from_slice(&7u64.to_le_bytes());
        entry.extend_from_slice(&1u64.to_le_bytes());
        entry.extend_from_slice(&5u64.to_le_bytes());
        entry.extend_from_slice(b"value");
        let bytes = file_of(1, 1, &entry);
        assert!(decode(&bytes).is_ok());
        for length in 0..bytes.len() {
            assert!(matches!(
                decode(&bytes[..length]),
                Err(BucketFileError::Truncated)
            ));
        }
        for position in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[position] ^= 0x01;
            assert!(decode(&damaged).is_err(), "byte {position} changed");
        }
    }

    #[test]
    fn an_unknown_entry_kind_is_refused() {
        let mut entry = Vec::new();
        entry.extend_from_slice(&7u64.to_le_bytes());
        entry.extend_from_slice(&1u64.to_le_bytes());
        entry.push(2);
        // A whole file with a checksum that matches: the kind is reported.
        let bytes = file_of(2, 1, &entry);
        assert!(matches!(
            decode(&bytes),
            Err(BucketFileError::UnknownEntryKind(2))
        ));
        // A kind byte damaged in a good file: the file is damaged.
        let mut damaged = encode(&sample_with_deletes());
        damaged[HEADER_LEN + 16] ^= 0x80;
        assert!(matches!(
            decode(&damaged),
            Err(BucketFileError::ChecksumMismatch)
        ));
    }

    #[test]
    fn writing_over_a_file_that_is_there_is_refused() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        write_bucket_file(&path, &sample()).expect("the file is written");
        let error = write_bucket_file(&path, &Bucket::new(1)).expect_err("the file is there");
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        let read = read_bucket_file(&path).expect("the file is read");
        assert_eq!(read.entries(), sample().entries());
    }

    /// The names of the files in the folder, sorted.
    fn names(folder: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn the_temporary_path_is_the_name_with_the_suffix_in_the_same_folder() {
        let path = Path::new("folder").join("bucket-000001");
        assert_eq!(
            temporary_path(&path),
            Path::new("folder").join("bucket-000001.tmp")
        );
        assert_eq!(BUCKET_FILE_TEMPORARY_SUFFIX, ".tmp");
    }

    #[test]
    fn after_a_write_the_folder_holds_the_real_name_and_no_temporary_name() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        write_bucket_file(&path, &sample()).expect("the file is written");
        assert_eq!(names(folder.path()), ["bucket"]);
    }

    #[test]
    fn a_leftover_temporary_file_does_not_stop_a_later_write_of_the_same_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        // Longer than the file, so bytes of it would stay if it were not
        // replaced as a whole.
        fs::write(folder.path().join("bucket.tmp"), vec![0xAB; 4096]).expect("a leftover");

        write_bucket_file(&path, &sample()).expect("the file is written");
        assert_eq!(names(folder.path()), ["bucket"]);
        let read = read_bucket_file(&path).expect("the file is read");
        assert_eq!(read.entries(), sample().entries());
    }

    #[test]
    fn a_write_that_fails_leaves_no_file_under_the_real_name() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        // A folder under the temporary name: the file cannot be written.
        fs::create_dir(folder.path().join("bucket.tmp")).expect("create a folder");

        write_bucket_file(&path, &sample()).expect_err("the write fails");
        assert_eq!(names(folder.path()), ["bucket.tmp"]);
    }

    #[test]
    fn a_refused_write_over_a_file_leaves_no_temporary_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        write_bucket_file(&path, &sample()).expect("the file is written");
        write_bucket_file(&path, &Bucket::new(1)).expect_err("the file is there");
        assert_eq!(names(folder.path()), ["bucket"]);
    }

    #[test]
    fn a_file_that_is_not_there_cannot_be_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let result = read_bucket_file(folder.path().join("missing"));
        match result {
            Err(BucketFileError::Io(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::NotFound)
            }
            other => panic!("expected an Io error, got {other:?}"),
        }
    }

    #[test]
    fn one_changed_byte_anywhere_is_refused() {
        for bucket in [sample(), sample_with_deletes(), Bucket::new(0)] {
            let bytes = encode(&bucket);
            for position in 0..bytes.len() {
                for change in [0x01, 0x80, 0xFF] {
                    let mut damaged = bytes.clone();
                    damaged[position] ^= change;
                    let result = decode(&damaged);
                    assert!(result.is_err(), "byte {position} changed by {change:#x}");
                    if position < MARKER.len() {
                        assert!(matches!(result, Err(BucketFileError::BadMarker)));
                    }
                    if position >= bytes.len() - CHECKSUM_LEN {
                        assert!(matches!(result, Err(BucketFileError::ChecksumMismatch)));
                    }
                }
            }
        }
    }

    #[test]
    fn a_changed_value_byte_is_a_checksum_mismatch() {
        let mut bytes = encode(&bucket_of(&[(1, 1, b"value")]));
        let position = bytes.len() - CHECKSUM_LEN - 1;
        bytes[position] ^= 0x20;
        assert!(matches!(
            decode(&bytes),
            Err(BucketFileError::ChecksumMismatch)
        ));
    }

    #[test]
    fn bytes_after_the_checksum_are_refused() {
        let mut bytes = encode(&sample());
        bytes.push(0);
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn a_file_cut_short_at_any_length_is_truncated() {
        for bucket in [sample(), sample_with_deletes(), Bucket::new(0)] {
            let bytes = encode(&bucket);
            for length in 0..bytes.len() {
                let result = decode(&bytes[..length]);
                assert!(
                    matches!(result, Err(BucketFileError::Truncated)),
                    "cut to {length} bytes: {result:?}"
                );
            }
        }
    }

    #[test]
    fn a_file_cut_short_on_disk_is_truncated() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let whole = encode(&sample());
        for length in [0, 5, 12, 20, whole.len() - 1] {
            let path = folder.path().join(format!("cut-{length}"));
            fs::write(&path, &whole[..length]).expect("the file is written");
            assert!(matches!(
                read_bucket_file(&path),
                Err(BucketFileError::Truncated)
            ));
        }
    }

    #[test]
    fn a_wrong_marker_is_refused() {
        let mut bytes = encode(&sample());
        bytes[..MARKER.len()].copy_from_slice(b"NOTABUCK");
        assert!(matches!(decode(&bytes), Err(BucketFileError::BadMarker)));
        assert!(matches!(
            decode(b"some other file, long enough to hold a header"),
            Err(BucketFileError::BadMarker)
        ));
        assert!(matches!(decode(b"abc"), Err(BucketFileError::BadMarker)));
    }

    #[test]
    fn an_unknown_version_is_refused() {
        for version in [0u32, 3, u32::MAX] {
            // A whole file of that version, with a checksum that matches.
            let mut bytes = encode(&sample());
            bytes.truncate(bytes.len() - CHECKSUM_LEN);
            bytes[MARKER.len()..MARKER.len() + 4].copy_from_slice(&version.to_le_bytes());
            let checksum = crc32(&bytes);
            bytes.extend_from_slice(&checksum.to_le_bytes());
            match decode(&bytes) {
                Err(BucketFileError::UnknownVersion(found)) => assert_eq!(found, version),
                other => panic!("expected UnknownVersion, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_count_larger_than_the_file_is_refused_without_wrong_data() {
        let mut bytes = encode(&Bucket::new(0));
        bytes.truncate(bytes.len() - CHECKSUM_LEN);
        bytes[MARKER.len() + 4..].copy_from_slice(&u64::MAX.to_le_bytes());
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        assert!(matches!(decode(&bytes), Err(BucketFileError::Truncated)));
    }

    #[test]
    fn the_errors_say_what_happened() {
        assert_eq!(
            BucketFileError::BadMarker.to_string(),
            "the file is not a bucket file"
        );
        assert_eq!(
            BucketFileError::UnknownVersion(7).to_string(),
            "the bucket file has the unknown version 7"
        );
        assert_eq!(
            BucketFileError::Truncated.to_string(),
            "the bucket file is cut short"
        );
        assert_eq!(
            BucketFileError::UnknownEntryKind(9).to_string(),
            "the bucket file has an entry of the unknown kind 9"
        );
        assert_eq!(
            BucketFileError::ChecksumMismatch.to_string(),
            "the checksum of the bucket file does not match"
        );
        let io = BucketFileError::Io(io::Error::new(io::ErrorKind::NotFound, "gone"));
        assert_eq!(io.to_string(), "the bucket file cannot be read: gone");
    }
}
