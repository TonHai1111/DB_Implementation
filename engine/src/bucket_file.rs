//! The bucket file: one bucket written to disk, and read back.
//!
//! A bucket file is written once and never changed. [`write_bucket_file`]
//! refuses to write over a file that is already there.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLIBUCKT"
//! 4          the format version, u32: 1
//! 8          the number of entries, u64
//! ...        the entries, one after the other, in arrival order
//! 4          the checksum, u32: the CRC-32 of every byte before it
//! ```
//!
//! One entry:
//!
//! ```text
//! bytes      what
//! 8          the key, u64
//! 8          the sequence number, u64
//! 8          the length of the value in bytes, u64
//! length     the value
//! ```
//!
//! The checksum is the CRC-32 of zip and PNG (polynomial `0xEDB88320`,
//! reflected). It is the last four bytes of the file.
//!
//! The capacity of the bucket is not in the file. A bucket that is read back
//! has the number of its entries as its capacity, so it is full.

use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use crate::bucket::Bucket;

/// The first bytes of every bucket file.
const MARKER: [u8; 8] = *b"PLIBUCKT";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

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
/// It fails when a file is already there, because a bucket file is never
/// changed, and when the file cannot be written.
pub fn write_bucket_file(path: impl AsRef<Path>, bucket: &Bucket) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(&encode(bucket))?;
    file.flush()
}

/// Reads the bucket file at `path` and returns its bucket.
///
/// The bucket has the entries that were written, in the same order, and the
/// number of them as its capacity. A file that is damaged in any way is an
/// error, never a bucket with wrong data.
pub fn read_bucket_file(path: impl AsRef<Path>) -> Result<Bucket, BucketFileError> {
    let bytes = fs::read(path).map_err(BucketFileError::Io)?;
    decode(&bytes)
}

/// The bytes of the bucket file of this bucket.
fn encode(bucket: &Bucket) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&(bucket.len() as u64).to_le_bytes());
    for entry in bucket.entries() {
        bytes.extend_from_slice(&entry.key().to_le_bytes());
        bytes.extend_from_slice(&entry.sequence().to_le_bytes());
        bytes.extend_from_slice(&(entry.value().len() as u64).to_le_bytes());
        bytes.extend_from_slice(entry.value());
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
    if version != VERSION {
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
        let length = usize::try_from(rest.u64()?).map_err(|_| BucketFileError::Truncated)?;
        let value = rest.take(length)?;
        bucket
            .insert(key, sequence, value)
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
pub fn crc32(bytes: &[u8]) -> u32 {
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

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Writes the bucket into a temporary folder and reads it back.
    fn round_trip(bucket: &Bucket) -> Bucket {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("bucket");
        write_bucket_file(&path, bucket).expect("the file is written");
        read_bucket_file(&path).expect("the file is read")
    }

    #[test]
    fn crc32_gives_the_known_check_values() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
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
        assert_eq!(read.get(5), Some((&b""[..], 3)));
    }

    #[test]
    fn a_bucket_with_a_large_value_makes_the_round_trip() {
        let large: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        let bucket = bucket_of(&[(1, 1, b"small"), (2, 2, &large), (3, 3, b"after")]);
        let read = round_trip(&bucket);
        assert_eq!(read.entries(), bucket.entries());
        assert_eq!(read.entries()[1].value(), &large[..]);
    }

    #[test]
    fn the_bucket_read_back_has_the_same_entries_in_the_same_order() {
        let bucket = sample();
        let read = round_trip(&bucket);
        let entries: Vec<(u64, u64, &[u8])> = read
            .entries()
            .iter()
            .map(|entry| (entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (30, 1, &b"thirty"[..]),
                (10, 2, &b""[..]),
                (30, 3, &b"thirty, newer"[..]),
                (u64::MAX, u64::MAX, &[0, 255, 7][..]),
            ]
        );
        assert_eq!(read.interval(), bucket.interval());
        assert_eq!(read.capacity(), 4);
        assert!(read.is_full());
    }

    #[test]
    fn the_file_has_the_documented_bytes() {
        let bytes = encode(&bucket_of(&[(0x0102, 0x0304, b"ab")]));
        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLIBUCKT");
        expected.extend_from_slice(&[1, 0, 0, 0]);
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x02, 0x01, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x04, 0x03, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(b"ab");
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(bytes, expected);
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
        for bucket in [sample(), Bucket::new(0)] {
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
        for bucket in [sample(), Bucket::new(0)] {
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
        for version in [0u32, 2, u32::MAX] {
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
            BucketFileError::ChecksumMismatch.to_string(),
            "the checksum of the bucket file does not match"
        );
        let io = BucketFileError::Io(io::Error::new(io::ErrorKind::NotFound, "gone"));
        assert_eq!(io.to_string(), "the bucket file cannot be read: gone");
    }
}
