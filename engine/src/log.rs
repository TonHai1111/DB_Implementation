//! The log: a file that records are added to the end of, and read back from.
//!
//! A store adds every put and delete to the end of its log before it
//! confirms it, so a crash loses nothing. [`LogWriter`] adds records and
//! [`read_log`] returns them.
//!
//! A crash in the middle of a write leaves a record that is cut short, or
//! bytes that never reached the disk as they were written. That is not an
//! error. Reading stops at the first record that is cut short or whose
//! checksum does not match. The records before it are returned, and it and
//! everything after it are left out. [`LogContents`] says whether the file
//! ended that way and how many bytes of it are good. [`LogWriter::open`]
//! cuts such a file back to its good length, so new records follow the last
//! complete one.
//!
//! A write to the file can fail after a part of its bytes are in the file:
//! when the disk is full, for example. [`LogWriter::append`] then returns
//! the error and cuts the file back to the end of the last list it added,
//! so nothing of the failed list stays and a later list follows the last
//! complete record. When the file cannot be cut back either, the writer
//! refuses every later list with an error, because a record behind the
//! half-written one would never be read back. The log must then be opened
//! again, which cuts the half-written part off.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLILOGFL"
//! 4          the format version, u32: 1
//! ...        the records, one after the other, in the order they were added
//! ```
//!
//! One record:
//!
//! ```text
//! bytes      what
//! 4          the length of the content in bytes, u32
//! 4          the checksum, u32: the CRC-32 of the four bytes of the length
//!            and of the content
//! length     the content
//! ```
//!
//! The content of a record that is a put. The value is the rest of the
//! content, so its length is the length of the content minus 17:
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 0, a put
//! 8          the key, u64
//! 8          the sequence number, u64
//! ...        the value
//! ```
//!
//! The content of a record that is a delete. It is always 17 bytes:
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 1, a delete
//! 8          the key, u64
//! 8          the sequence number, u64
//! ```
//!
//! The checksum is [`crc32`], the CRC-32 of the bucket file.
//!
//! A record whose checksum matches but whose content is not one of the two
//! above (another kind, a content shorter than 17 bytes, a delete with a
//! value) is treated like a record whose checksum does not match: reading
//! stops there.
//!
//! A file that ends inside its header, an empty file too, is an empty log
//! with a damaged end, and none of its bytes are good.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::bucket_file::crc32;

/// The first bytes of every log file.
const MARKER: [u8; 8] = *b"PLILOGFL";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

/// The bytes before the records: marker and version.
const HEADER_LEN: usize = MARKER.len() + 4;

/// The bytes of a record before its content: length and checksum.
const RECORD_HEADER_LEN: usize = 4 + 4;

/// The bytes of a content before the value: kind, key and sequence number.
const CONTENT_FIXED_LEN: usize = 1 + 8 + 8;

/// The kind of a record that is a put.
const KIND_PUT: u8 = 0;

/// The kind of a record that is a delete.
const KIND_DELETE: u8 = 1;

/// One record of the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRecord {
    /// The key got this value.
    Put {
        /// The key.
        key: u64,
        /// The sequence number of the put.
        sequence: u64,
        /// The value. It may be empty.
        value: Vec<u8>,
    },
    /// The key was deleted.
    Delete {
        /// The key.
        key: u64,
        /// The sequence number of the delete.
        sequence: u64,
    },
}

/// What [`read_log`] found in a log file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogContents {
    /// Every complete record, in the order they were added.
    pub records: Vec<LogRecord>,
    /// Whether the file ended with a damaged or half-written part, which is
    /// not in `records`.
    pub damaged_end: bool,
    /// How many bytes of the file are good: the header and the complete
    /// records. It is 0 when the file ends inside its header.
    pub good_len: u64,
}

/// Why a log file could not be read.
#[derive(Debug)]
pub enum LogError {
    /// The file cannot be read: it is missing, for example.
    Io(io::Error),
    /// The file does not start with the marker, so it is not a log file.
    BadMarker,
    /// The file has a format version this code does not know.
    UnknownVersion(u32),
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogError::Io(error) => write!(f, "the log file cannot be read: {error}"),
            LogError::BadMarker => write!(f, "the file is not a log file"),
            LogError::UnknownVersion(version) => {
                write!(f, "the log file has the unknown version {version}")
            }
        }
    }
}

impl std::error::Error for LogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            LogError::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for LogError {
    fn from(error: io::Error) -> Self {
        LogError::Io(error)
    }
}

/// Reads the log file at `path` and returns every complete record, in
/// order.
///
/// A damaged or half-written end is not an error: see [`LogContents`].
pub fn read_log(path: impl AsRef<Path>) -> Result<LogContents, LogError> {
    let bytes = fs::read(path)?;
    parse(&bytes)
}

/// Adds records to the end of a log file.
#[derive(Debug)]
pub struct LogWriter {
    file: File,
    /// How many bytes of the file are good: the header and every list
    /// added without an error. The next list is written here.
    good_len: u64,
    /// Whether a write failed and the file could not be cut back to
    /// `good_len`. Nothing is added after that.
    broken: bool,
    /// Makes the next write fail after this many of its bytes are in the
    /// file, like a disk that gets full.
    #[cfg(test)]
    fail_next_write_after: Option<usize>,
    /// Makes cutting the file back after a failed write fail too.
    #[cfg(test)]
    fail_cut_back: bool,
}

impl LogWriter {
    /// Creates the log file at `path`, or opens the one that is there to add
    /// to it.
    ///
    /// A log with a damaged end is first cut back to its good length, so new
    /// records follow the last complete one. A file that is not a log, or
    /// has an unknown version, is refused and not changed.
    pub fn open(path: impl AsRef<Path>) -> Result<LogWriter, LogError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let contents = parse(&bytes)?;
        if contents.damaged_end {
            file.set_len(contents.good_len)?;
        }
        file.seek(SeekFrom::Start(contents.good_len))?;
        let mut good_len = contents.good_len;
        if good_len == 0 {
            let mut header = Vec::with_capacity(HEADER_LEN);
            header.extend_from_slice(&MARKER);
            header.extend_from_slice(&VERSION.to_le_bytes());
            file.write_all(&header)?;
            good_len = HEADER_LEN as u64;
        }
        Ok(LogWriter {
            file,
            good_len,
            broken: false,
            #[cfg(test)]
            fail_next_write_after: None,
            #[cfg(test)]
            fail_cut_back: false,
        })
    }

    /// Adds `records` to the end of the log, in order, with one write to the
    /// file.
    ///
    /// The records are not forced to disk: that is [`LogWriter::sync`].
    /// A value of 4 GiB or more does not fit a record and is an error, and
    /// then nothing is written.
    ///
    /// When the write to the file fails, the error is returned and the file
    /// is cut back to where it ended before, so nothing of `records` stays
    /// in the log and the next list follows the last complete record. When
    /// the file cannot be cut back either, this and every later call
    /// returns an error and writes nothing, until the log is opened again.
    pub fn append(&mut self, records: &[LogRecord]) -> io::Result<()> {
        if self.broken {
            return Err(io::Error::other(
                "an earlier write to the log failed and could not be cut off: \
                 open the log again",
            ));
        }
        let mut bytes = Vec::new();
        for record in records {
            encode(record, &mut bytes)?;
        }
        match self.write(&bytes) {
            Ok(()) => {
                self.good_len += bytes.len() as u64;
                Ok(())
            }
            Err(error) => {
                self.broken = self.cut_back().is_err();
                Err(error)
            }
        }
    }

    /// Cuts the file back to its good length after a failed write, and
    /// moves to its end.
    fn cut_back(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_cut_back {
            return Err(io::Error::other("the test made the cut fail"));
        }
        self.file.set_len(self.good_len)?;
        self.file.seek(SeekFrom::Start(self.good_len))?;
        Ok(())
    }

    /// Writes `bytes` at the end of the file with one write.
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        if let Some(written) = self.fail_next_write_after.take() {
            self.file.write_all(&bytes[..written.min(bytes.len())])?;
            return Err(io::Error::other("the test made the write fail"));
        }
        self.file.write_all(bytes)
    }

    /// The length of the log file in bytes: the header and every record
    /// added without an error. An empty log has the 12 bytes of its header.
    pub fn file_len(&self) -> u64 {
        self.good_len
    }

    /// Starts the log again, empty: every record is cut off, and the file
    /// keeps its header. The next records follow the header.
    ///
    /// The store calls this at a save point, when everything the log holds
    /// is in other files. What a failed write left in the file is cut off
    /// too, so the writer takes records again after it. When the file
    /// cannot be cut, the error is returned and the writer is as it was.
    pub fn clear(&mut self) -> io::Result<()> {
        self.file.set_len(HEADER_LEN as u64)?;
        self.file.seek(SeekFrom::Start(HEADER_LEN as u64))?;
        self.good_len = HEADER_LEN as u64;
        self.broken = false;
        Ok(())
    }

    /// Forces everything added so far to disk.
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

/// Adds the bytes of one record to `bytes`.
fn encode(record: &LogRecord, bytes: &mut Vec<u8>) -> io::Result<()> {
    let (kind, key, sequence, value) = match record {
        LogRecord::Put {
            key,
            sequence,
            value,
        } => (KIND_PUT, *key, *sequence, value.as_slice()),
        LogRecord::Delete { key, sequence } => (KIND_DELETE, *key, *sequence, &[][..]),
    };
    let length = u32::try_from(CONTENT_FIXED_LEN + value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the value is too large for a log record",
        )
    })?;
    let mut checked = Vec::with_capacity(4 + CONTENT_FIXED_LEN + value.len());
    checked.extend_from_slice(&length.to_le_bytes());
    checked.push(kind);
    checked.extend_from_slice(&key.to_le_bytes());
    checked.extend_from_slice(&sequence.to_le_bytes());
    checked.extend_from_slice(value);
    let checksum = crc32(&checked);
    bytes.extend_from_slice(&checked[..4]);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes.extend_from_slice(&checked[4..]);
    Ok(())
}

/// Reads the bytes of a whole log file.
fn parse(bytes: &[u8]) -> Result<LogContents, LogError> {
    let marker_len = bytes.len().min(MARKER.len());
    if bytes[..marker_len] != MARKER[..marker_len] {
        return Err(LogError::BadMarker);
    }
    if bytes.len() < HEADER_LEN {
        return Ok(LogContents {
            records: Vec::new(),
            damaged_end: true,
            good_len: 0,
        });
    }
    let version = u32_at(bytes, MARKER.len());
    if version != VERSION {
        return Err(LogError::UnknownVersion(version));
    }

    let mut records = Vec::new();
    let mut good = HEADER_LEN;
    while good < bytes.len() {
        match parse_record(&bytes[good..]) {
            Some((record, len)) => {
                records.push(record);
                good += len;
            }
            None => break,
        }
    }
    Ok(LogContents {
        records,
        damaged_end: good < bytes.len(),
        good_len: good as u64,
    })
}

/// Reads the record at the start of `bytes` and returns it with the number
/// of bytes it takes, or nothing when it is cut short or damaged.
fn parse_record(bytes: &[u8]) -> Option<(LogRecord, usize)> {
    if bytes.len() < RECORD_HEADER_LEN {
        return None;
    }
    let length = usize::try_from(u32_at(bytes, 0)).ok()?;
    let checksum = u32_at(bytes, 4);
    let end = RECORD_HEADER_LEN.checked_add(length)?;
    let content = bytes.get(RECORD_HEADER_LEN..end)?;
    let mut checked = Vec::with_capacity(4 + length);
    checked.extend_from_slice(&bytes[..4]);
    checked.extend_from_slice(content);
    if crc32(&checked) != checksum || length < CONTENT_FIXED_LEN {
        return None;
    }
    let key = u64_at(content, 1);
    let sequence = u64_at(content, 9);
    let value = &content[CONTENT_FIXED_LEN..];
    let record = match content[0] {
        KIND_PUT => LogRecord::Put {
            key,
            sequence,
            value: value.to_vec(),
        },
        KIND_DELETE if value.is_empty() => LogRecord::Delete { key, sequence },
        _ => return None,
    };
    Some((record, end))
}

/// The u32 at `at`. The caller has checked that the four bytes are there.
fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

/// The u64 at `at`. The caller has checked that the eight bytes are there.
fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(key: u64, sequence: u64, value: &[u8]) -> LogRecord {
        LogRecord::Put {
            key,
            sequence,
            value: value.to_vec(),
        }
    }

    fn delete(key: u64, sequence: u64) -> LogRecord {
        LogRecord::Delete { key, sequence }
    }

    /// A few records of every shape, small enough to damage byte by byte.
    fn small_records() -> Vec<LogRecord> {
        vec![
            put(7, 1, b"seven"),
            delete(7, 2),
            put(u64::MAX, 3, b""),
            put(0, 4, b"zero"),
            delete(9, 5),
        ]
    }

    /// Writes `records` to a new log at `path` and returns the bytes of the
    /// file.
    fn write_log(path: &Path, records: &[LogRecord]) -> Vec<u8> {
        let mut writer = LogWriter::open(path).expect("the log is created");
        writer.append(records).expect("the records are added");
        writer.sync().expect("the log is forced to disk");
        fs::read(path).expect("the log is there")
    }

    /// Where each record of `records` ends in a file that holds them.
    fn record_ends(records: &[LogRecord]) -> Vec<usize> {
        let mut ends = Vec::new();
        let mut bytes = Vec::new();
        for record in records {
            encode(record, &mut bytes).expect("the record fits");
            ends.push(HEADER_LEN + bytes.len());
        }
        ends
    }

    #[test]
    fn file_len_is_the_header_and_every_record_added() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::open(&path).expect("the log is created");
        assert_eq!(writer.file_len(), HEADER_LEN as u64);
        let records = small_records();
        writer.append(&records[..2]).expect("the records are added");
        assert_eq!(writer.file_len(), record_ends(&records)[1] as u64);
        writer.append(&records[2..]).expect("the records are added");
        let file_len = fs::metadata(&path).expect("the log is there").len();
        assert_eq!(writer.file_len(), file_len);
        drop(writer);
        // A log that is opened again has the length of its file.
        let writer = LogWriter::open(&path).expect("the log is opened");
        assert_eq!(writer.file_len(), file_len);
    }

    #[test]
    fn clear_starts_the_log_again_empty_and_new_records_follow_the_header() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::open(&path).expect("the log is created");
        writer
            .append(&small_records())
            .expect("the records are added");
        writer.clear().expect("the log is started again");
        assert_eq!(writer.file_len(), HEADER_LEN as u64);
        let empty = read_log(&path).expect("the log is read");
        assert_eq!(empty.records, []);
        assert!(!empty.damaged_end);
        assert_eq!(empty.good_len, HEADER_LEN as u64);

        let later = [put(3, 6, b"three"), delete(3, 7)];
        writer.append(&later).expect("the records are added");
        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, later);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, writer.file_len());
        // A writer whose failed write could not be cut off takes records
        // again after a clear.
        writer.fail_next_write_after = Some(5);
        writer.fail_cut_back = true;
        writer.append(&later).expect_err("the write fails");
        writer.append(&later).expect_err("the writer refuses");
        writer.fail_cut_back = false;
        writer.clear().expect("the log is started again");
        writer.append(&later).expect("the records are added");
        assert_eq!(read_log(&path).expect("the log is read").records, later);
        // Clearing an empty log changes nothing.
        writer.clear().expect("the log is started again");
        writer.clear().expect("the log is started again");
        assert_eq!(fs::read(&path).expect("the log is there").len(), HEADER_LEN);
    }

    #[test]
    fn puts_and_deletes_are_read_back_in_order() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let large: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        let records = vec![
            put(1, 1, b"one"),
            put(2, 2, b""),
            delete(1, 3),
            put(3, 4, &large),
            delete(u64::MAX, u64::MAX),
        ];

        let mut writer = LogWriter::open(&path).expect("the log is created");
        writer.append(&records[..2]).expect("added");
        writer.append(&records[2..]).expect("added");
        writer.sync().expect("forced to disk");

        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, records);
        assert!(!contents.damaged_end);
        let file_len = fs::metadata(&path).expect("the log is there").len();
        assert_eq!(contents.good_len, file_len);
    }

    #[test]
    fn the_file_has_the_documented_bytes() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let bytes = write_log(&path, &[put(0x0102, 3, b"ab"), delete(4, 5)]);

        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLILOGFL");
        expected.extend_from_slice(&1u32.to_le_bytes());

        let mut content = vec![0u8];
        content.extend_from_slice(&0x0102u64.to_le_bytes());
        content.extend_from_slice(&3u64.to_le_bytes());
        content.extend_from_slice(b"ab");
        let mut checked = 19u32.to_le_bytes().to_vec();
        checked.extend_from_slice(&content);
        expected.extend_from_slice(&19u32.to_le_bytes());
        expected.extend_from_slice(&crc32(&checked).to_le_bytes());
        expected.extend_from_slice(&content);

        let mut content = vec![1u8];
        content.extend_from_slice(&4u64.to_le_bytes());
        content.extend_from_slice(&5u64.to_le_bytes());
        let mut checked = 17u32.to_le_bytes().to_vec();
        checked.extend_from_slice(&content);
        expected.extend_from_slice(&17u32.to_le_bytes());
        expected.extend_from_slice(&crc32(&checked).to_le_bytes());
        expected.extend_from_slice(&content);

        assert_eq!(bytes, expected);
    }

    #[test]
    fn a_new_log_is_empty() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let writer = LogWriter::open(&path).expect("the log is created");
        writer.sync().expect("forced to disk");

        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, Vec::new());
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, HEADER_LEN as u64);

        // Adding no record changes nothing.
        let mut writer = LogWriter::open(&path).expect("the log is opened");
        writer.append(&[]).expect("nothing is added");
        assert_eq!(read_log(&path).expect("the log is read"), contents);
    }

    #[test]
    fn a_log_cut_at_every_length_gives_exactly_the_whole_records() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let bytes = write_log(&path, &records);
        let ends = record_ends(&records);
        assert_eq!(*ends.last().expect("records"), bytes.len());

        for len in 0..=bytes.len() {
            fs::write(&path, &bytes[..len]).expect("the log is cut");
            let contents = read_log(&path).expect("a cut log is read");

            let whole = ends.iter().filter(|end| **end <= len).count();
            assert_eq!(contents.records, records[..whole], "cut at {len}");
            let good_len = if len < HEADER_LEN {
                0
            } else if whole == 0 {
                HEADER_LEN
            } else {
                ends[whole - 1]
            };
            assert_eq!(contents.good_len, good_len as u64, "cut at {len}");
            // A file that ends inside its header has a damaged end, the
            // empty file too.
            let damaged_end = len < HEADER_LEN || good_len != len;
            assert_eq!(contents.damaged_end, damaged_end, "cut at {len}");
        }
    }

    #[test]
    fn a_file_that_ends_inside_its_header_is_an_empty_log_with_a_damaged_end() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let bytes = write_log(&path, &[]);
        assert_eq!(bytes.len(), HEADER_LEN);

        for len in 0..HEADER_LEN {
            fs::write(&path, &bytes[..len]).expect("the log is cut");
            let contents = read_log(&path).expect("a cut log is read");
            assert_eq!(contents.records, Vec::new());
            assert!(contents.damaged_end);
            assert_eq!(contents.good_len, 0);
        }
    }

    #[test]
    fn one_changed_byte_never_gives_a_wrong_record() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let bytes = write_log(&path, &records);
        let ends = record_ends(&records);

        for position in 0..bytes.len() {
            for change in [0x01u8, 0x10, 0x80, 0xFF] {
                let mut damaged = bytes.clone();
                damaged[position] ^= change;
                fs::write(&path, &damaged).expect("the log is damaged");

                let what = format!("byte {position} changed by {change:#04x}");
                if position < MARKER.len() {
                    let error = read_log(&path).expect_err(&what);
                    assert!(matches!(error, LogError::BadMarker), "{what}");
                    continue;
                }
                if position < HEADER_LEN {
                    let error = read_log(&path).expect_err(&what);
                    assert!(matches!(error, LogError::UnknownVersion(_)), "{what}");
                    continue;
                }
                // The records before the changed one are returned, and the
                // changed one and those after it are not.
                let before = ends.iter().filter(|end| **end <= position).count();
                let contents = read_log(&path).expect(&what);
                assert_eq!(contents.records, records[..before], "{what}");
                assert!(contents.damaged_end, "{what}");
                let good_len = if before == 0 {
                    HEADER_LEN
                } else {
                    ends[before - 1]
                };
                assert_eq!(contents.good_len, good_len as u64, "{what}");
            }
        }
    }

    #[test]
    fn a_record_with_a_matching_checksum_and_a_wrong_content_ends_the_log() {
        // Content that no writer produces: an unknown kind, a content too
        // short for a key and a sequence number, a delete with a value.
        let mut unknown_kind = vec![2u8];
        unknown_kind.extend_from_slice(&[0; 16]);
        let mut delete_with_value = vec![KIND_DELETE];
        delete_with_value.extend_from_slice(&[0; 17]);
        for content in [unknown_kind, vec![KIND_PUT; 5], delete_with_value] {
            let mut bytes = MARKER.to_vec();
            bytes.extend_from_slice(&VERSION.to_le_bytes());
            encode(&put(1, 1, b"good"), &mut bytes).expect("the record fits");
            let good_len = bytes.len();
            let mut checked = (content.len() as u32).to_le_bytes().to_vec();
            checked.extend_from_slice(&content);
            bytes.extend_from_slice(&checked[..4]);
            bytes.extend_from_slice(&crc32(&checked).to_le_bytes());
            bytes.extend_from_slice(&content);
            encode(&put(2, 2, b"after"), &mut bytes).expect("the record fits");

            let contents = parse(&bytes).expect("the log is read");
            assert_eq!(contents.records, vec![put(1, 1, b"good")]);
            assert!(contents.damaged_end);
            assert_eq!(contents.good_len, good_len as u64);
        }
    }

    #[test]
    fn a_wrong_marker_is_refused() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut bytes = write_log(&path, &small_records());
        bytes[..8].copy_from_slice(b"PLIBUCKT");
        fs::write(&path, &bytes).expect("the file is written");

        assert!(matches!(read_log(&path), Err(LogError::BadMarker)));
        // The writer refuses the file too, and leaves it as it is.
        assert!(matches!(LogWriter::open(&path), Err(LogError::BadMarker)));
        assert_eq!(fs::read(&path).expect("the file is there"), bytes);

        // A short file that is not the start of the marker is not a log.
        fs::write(&path, b"abc").expect("the file is written");
        assert!(matches!(read_log(&path), Err(LogError::BadMarker)));
        assert!(matches!(LogWriter::open(&path), Err(LogError::BadMarker)));
        assert_eq!(fs::read(&path).expect("the file is there"), b"abc");
    }

    #[test]
    fn an_unknown_version_is_refused() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut bytes = write_log(&path, &small_records());
        bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
        fs::write(&path, &bytes).expect("the file is written");

        assert!(matches!(read_log(&path), Err(LogError::UnknownVersion(2))));
        assert!(matches!(
            LogWriter::open(&path),
            Err(LogError::UnknownVersion(2))
        ));
        assert_eq!(fs::read(&path).expect("the file is there"), bytes);
    }

    #[test]
    fn a_missing_file_cannot_be_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let error = read_log(folder.path().join("missing")).expect_err("no file");
        assert!(matches!(error, LogError::Io(_)));
        assert!(std::error::Error::source(&error).is_some());
    }

    #[test]
    fn the_errors_say_what_is_wrong() {
        let io = LogError::from(io::Error::other("no"));
        assert!(io.to_string().contains("cannot be read"));
        assert!(LogError::BadMarker.to_string().contains("not a log file"));
        assert!(LogError::UnknownVersion(9).to_string().contains('9'));
    }

    #[test]
    fn records_added_to_a_whole_log_follow_the_ones_that_are_there() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        write_log(&path, &records[..3]);

        let mut writer = LogWriter::open(&path).expect("the log is opened");
        writer.append(&records[3..]).expect("added");

        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, records);
        assert!(!contents.damaged_end);
    }

    #[test]
    fn records_added_to_a_log_with_a_damaged_end_follow_the_last_whole_one() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let bytes = write_log(&path, &records);
        let ends = record_ends(&records);
        let more = [put(100, 6, b"more"), delete(100, 7)];

        // The end is cut in the middle of the last record, and inside the
        // header; and a record in the middle is damaged.
        let mut changed = bytes.clone();
        changed[ends[1] + 10] ^= 0x04;
        let cases = [
            (bytes[..bytes.len() - 3].to_vec(), 4),
            (bytes[..5].to_vec(), 0),
            (Vec::new(), 0),
            (changed, 2),
        ];
        for (damaged, whole) in cases {
            fs::write(&path, &damaged).expect("the log is damaged");
            assert!(read_log(&path).expect("read").damaged_end);

            let mut writer = LogWriter::open(&path).expect("the log is opened");
            // Opening alone already cuts the damaged end off.
            let cut = read_log(&path).expect("the log is read");
            assert_eq!(cut.records, records[..whole]);
            assert!(!cut.damaged_end);

            writer.append(&more).expect("added");
            writer.sync().expect("forced to disk");

            let mut expected = records[..whole].to_vec();
            expected.extend_from_slice(&more);
            let contents = read_log(&path).expect("the log is read");
            assert_eq!(contents.records, expected);
            assert!(!contents.damaged_end);
            let file_len = fs::metadata(&path).expect("the log is there").len();
            assert_eq!(contents.good_len, file_len);
        }
    }

    #[test]
    fn records_added_after_a_failed_write_follow_the_last_whole_one() {
        let records = small_records();
        let failed = [put(50, 6, b"this record is cut short"), delete(50, 7)];
        let more = [put(100, 8, b"more"), delete(100, 9)];
        let mut failed_bytes = Vec::new();
        for record in &failed {
            encode(record, &mut failed_bytes).expect("the record fits");
        }

        // The write fails with none, a part, one whole record and a part of
        // the next, and all of its bytes in the file.
        for written in [0, 1, 20, failed_bytes.len() - 3, failed_bytes.len()] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let path = folder.path().join("log");
            let mut writer = LogWriter::open(&path).expect("the log is created");
            writer.append(&records).expect("added");
            let good = fs::read(&path).expect("the log is there");

            writer.fail_next_write_after = Some(written);
            writer
                .append(&failed)
                .expect_err("the write fails, so the append fails");
            // None of the failed list stays, not even a whole record of it.
            assert_eq!(fs::read(&path).expect("the log is there"), good);

            writer.append(&more).expect("added after the failed write");
            writer.sync().expect("forced to disk");

            let mut expected = records.clone();
            expected.extend_from_slice(&more);
            let contents = read_log(&path).expect("the log is read");
            assert_eq!(contents.records, expected, "{written} bytes written");
            assert!(!contents.damaged_end);
            let file_len = fs::metadata(&path).expect("the log is there").len();
            assert_eq!(contents.good_len, file_len);

            // Opening the log again cuts nothing off.
            drop(writer);
            LogWriter::open(&path).expect("the log is opened");
            assert_eq!(read_log(&path).expect("read").records, expected);
        }
    }

    #[test]
    fn a_failed_write_after_a_reopen_and_a_damaged_end_is_cut_back() {
        // The good length the writer keeps is right after every way to
        // open a log: a new one, a whole one and one with a damaged end.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let bytes = write_log(&path, &records);
        let more = [put(100, 6, b"more")];

        for (start, whole) in [
            (bytes.clone(), 5),
            (bytes[..bytes.len() - 3].to_vec(), 4),
            (bytes[..5].to_vec(), 0),
            (Vec::new(), 0),
        ] {
            fs::write(&path, &start).expect("the log is written");
            let mut writer = LogWriter::open(&path).expect("the log is opened");
            writer.fail_next_write_after = Some(10);
            writer.append(&more).expect_err("the write fails");
            writer.append(&more).expect("added after the failed write");

            let mut expected = records[..whole].to_vec();
            expected.extend_from_slice(&more);
            let contents = read_log(&path).expect("the log is read");
            assert_eq!(contents.records, expected);
            assert!(!contents.damaged_end);
        }
    }

    #[test]
    fn a_writer_that_cannot_cut_a_failed_write_off_refuses_every_later_append() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let mut writer = LogWriter::open(&path).expect("the log is created");
        writer.append(&records).expect("added");

        writer.fail_next_write_after = Some(10);
        writer.fail_cut_back = true;
        writer
            .append(&[put(50, 6, b"cut short")])
            .expect_err("the write fails");
        writer.fail_cut_back = false;
        let half_written = fs::read(&path).expect("the log is there");

        // Nothing is added behind the half-written record, not even an
        // empty list is accepted, and the file is not changed.
        for _ in 0..2 {
            let error = writer
                .append(&[put(100, 7, b"more")])
                .expect_err("the writer is closed");
            assert!(error.to_string().contains("open the log again"), "{error}");
        }
        writer.append(&[]).expect_err("the writer is closed");
        assert_eq!(fs::read(&path).expect("the log is there"), half_written);

        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, records);
        assert!(contents.damaged_end);

        // Opening the log again cuts the half-written record off.
        drop(writer);
        let mut writer = LogWriter::open(&path).expect("the log is opened");
        writer.append(&[put(100, 7, b"more")]).expect("added");
        let mut expected = records.clone();
        expected.push(put(100, 7, b"more"));
        let contents = read_log(&path).expect("the log is read");
        assert_eq!(contents.records, expected);
        assert!(!contents.damaged_end);
    }

    #[test]
    fn a_list_of_records_is_added_with_one_write() {
        // The write is made to fail after some bytes past the end of the
        // first record, and the cut after it too, so the file keeps what
        // the failed write put there. One write of the whole list leaves
        // exactly that many bytes. One write for each record would leave
        // only the bytes of the first record.
        let records = small_records();
        let mut together = Vec::new();
        for record in &records {
            encode(record, &mut together).expect("the record fits");
        }
        let first_record_len = record_ends(&records)[0] - HEADER_LEN;
        let written = first_record_len + 5;
        assert!(written < together.len());

        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::open(&path).expect("the log is created");
        writer.fail_next_write_after = Some(written);
        writer.fail_cut_back = true;
        writer.append(&records).expect_err("the write fails");

        let bytes = fs::read(&path).expect("the log is there");
        assert_eq!(bytes.len(), HEADER_LEN + written);
        assert_eq!(bytes[HEADER_LEN..], together[..written]);
    }
}
