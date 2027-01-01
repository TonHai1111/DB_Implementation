//! The log: a file that records are added to the end of, and read back from.
//!
//! A store adds every put and delete to the end of its log before it
//! confirms it, so a crash loses nothing. [`LogWriter`] adds records and
//! [`read_log`] returns them.
//!
//! A log holds keys of one key type, any type that is a [`Key`]. The file
//! names its key type, and a log is read and added to as a log of that
//! type only.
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
//! The format has two versions. A new log is made as version 2. A log of
//! version 1 is still read, as a log of `u64` keys, and added to: see
//! "The file format, version 1" below.
//!
//! # The file format, version 2
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLILOGFL"
//! 4          the format version, u32: 2
//! 1          the key type of the file, u8: the number `KeyType::tag` gives
//! ...        the records, one after the other, in the order they were added
//! ```
//!
//! The key types and their numbers are 1 for `u64`, 2 for `i64`, 3 for
//! `FloatKey` and 4 for `String`. Every key of a file is of the key type of
//! the file. The bytes of a key are the ones `Key::write_to` writes: 8 bytes
//! for a number, and for text its length in bytes, a `u32`, and then its
//! bytes in UTF-8. The module `key` describes them.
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
//! content, so its length is what is left of the length of the content
//! after the kind, the key and the sequence number:
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 0, a put
//! ...        the key, the bytes `Key::write_to` writes
//! 8          the sequence number, u64
//! ...        the value
//! ```
//!
//! The content of a record that is a delete. It ends with its sequence
//! number:
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 1, a delete
//! ...        the key, the bytes `Key::write_to` writes
//! 8          the sequence number, u64
//! ```
//!
//! The checksum is [`crc32`], the CRC-32 of the bucket file.
//!
//! A record whose checksum matches but whose content is not one of the two
//! above is treated like a record whose checksum does not match: reading
//! stops there. That is a record of another kind, a content that ends
//! before its sequence number does, a delete with a value, and a key whose
//! bytes are not a key of the key type of the file: text that is cut short
//! or is not UTF-8, or the bits of a "not a number".
//!
//! A file that ends inside its header, an empty file too, is an empty log
//! with a damaged end, and none of its bytes are good.
//!
//! A file with a key type that has no number above is refused, and so is a
//! file that is read, or opened to add to it, as a log of another key type
//! than its own. Neither changes the file.
//!
//! # The file format, version 1
//!
//! Version 1 is the format from before a log named its key type. It
//! differs from version 2 in three things: the format version in the file
//! is 1, there is no byte for the key type, so the records follow the
//! format version, and every key is a `u64`, 8 bytes:
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLILOGFL"
//! 4          the format version, u32: 1
//! ...        the records, one after the other, in the order they were added
//! ```
//!
//! The content of a record that is a put, and of one that is a delete:
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 0, a put
//! 8          the key, u64
//! 8          the sequence number, u64
//! ...        the value
//! ```
//!
//! ```text
//! bytes      what
//! 1          the kind of the record, u8: 1, a delete
//! 8          the key, u64
//! 8          the sequence number, u64
//! ```
//!
//! A log of version 1 is a log of `u64` keys: as a log of another key type
//! it is refused. A record of a `u64` key has the same bytes in both
//! versions, because `Key::write_to` writes a `u64` as the same 8 bytes.
//! This is why a file of version 1 is added to and not rewritten:
//! [`LogWriter::open`] keeps it as version 1, and the records it adds are
//! records of version 1 as they are. The file becomes one of version 2 when
//! the log is started again with [`LogWriter::clear`], which is the moment
//! it holds no record that would have to be kept.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::path::Path;

use crate::bucket_file::crc32;
use crate::key::{Key, KeyType};

/// The first bytes of every log file.
const MARKER: [u8; 8] = *b"PLILOGFL";

/// The format version this code writes.
const VERSION: u32 = 2;

/// The format version from before a log named its key type. It is read,
/// and added to, as a log of `u64` keys.
const VERSION_1: u32 = 1;

/// The bytes before the records of a version 1 file: marker and version.
const HEADER_LEN_1: usize = MARKER.len() + 4;

/// The bytes before the records: marker, version and key type.
const HEADER_LEN: usize = HEADER_LEN_1 + 1;

/// The bytes of a record before its content: length and checksum.
const RECORD_HEADER_LEN: usize = 4 + 4;

/// The kind of a record that is a put.
const KIND_PUT: u8 = 0;

/// The kind of a record that is a delete.
const KIND_DELETE: u8 = 1;

/// One record of the log, with a key of the type `K`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRecord<K: Key = u64> {
    /// The key got this value.
    Put {
        /// The key.
        key: K,
        /// The sequence number of the put.
        sequence: u64,
        /// The value. It may be empty.
        value: Vec<u8>,
    },
    /// The key was deleted.
    Delete {
        /// The key.
        key: K,
        /// The sequence number of the delete.
        sequence: u64,
    },
}

/// What [`read_log`] found in a log file of keys of the type `K`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogContents<K: Key = u64> {
    /// Every complete record, in the order they were added.
    pub records: Vec<LogRecord<K>>,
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
    /// The file holds keys of another key type than the one it was read or
    /// opened as. A file of version 1 holds `u64` keys.
    WrongKeyType {
        /// The key type of the file.
        file: KeyType,
        /// The key type the file was read or opened as.
        expected: KeyType,
    },
    /// The file names a key type this code does not know. This is the byte
    /// the file has for it.
    UnknownKeyType(u8),
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogError::Io(error) => write!(f, "the log file cannot be read: {error}"),
            LogError::BadMarker => write!(f, "the file is not a log file"),
            LogError::UnknownVersion(version) => {
                write!(f, "the log file has the unknown version {version}")
            }
            LogError::WrongKeyType { file, expected } => write!(
                f,
                "the log file holds keys of the type {}, and keys of the type {} were expected",
                file.name(),
                expected.name()
            ),
            LogError::UnknownKeyType(tag) => {
                write!(f, "the log file has the unknown key type {tag}")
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

/// Reads the log file at `path` as a log of keys of the type `K`, and
/// returns every complete record, in order.
///
/// A damaged or half-written end is not an error: see [`LogContents`].
///
/// A log of another key type than `K` is refused with
/// [`LogError::WrongKeyType`]. A log of version 1 holds `u64` keys, so it
/// is read as `u64` only.
pub fn read_log<K: Key>(path: impl AsRef<Path>) -> Result<LogContents<K>, LogError> {
    let bytes = fs::read(path)?;
    Ok(parse(&bytes)?.contents)
}

/// Adds records with keys of the type `K` to the end of a log file.
#[derive(Debug)]
pub struct LogWriter<K: Key = u64> {
    file: File,
    /// How many bytes of the file are good: the header and every list
    /// added without an error. The next list is written here.
    good_len: u64,
    /// Whether the file is of version 1. It then stays so until `clear`.
    version_1: bool,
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
    /// The key type of the records.
    key: PhantomData<K>,
}

impl<K: Key> LogWriter<K> {
    /// Creates the log file at `path`, or opens the one that is there to add
    /// to it.
    ///
    /// A new log is made as version 2, with the key type `K`. A log of
    /// version 1, which holds `u64` keys, stays a file of version 1: the
    /// records that are added to it have the same bytes in both versions.
    ///
    /// A log with a damaged end is first cut back to its good length, so new
    /// records follow the last complete one. A file that is not a log, has
    /// an unknown version or an unknown key type, or holds keys of another
    /// key type than `K`, is refused and not changed.
    pub fn open(path: impl AsRef<Path>) -> Result<LogWriter<K>, LogError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let Parsed {
            contents,
            version_1,
        } = parse::<K>(&bytes)?;
        if contents.damaged_end {
            file.set_len(contents.good_len)?;
        }
        file.seek(SeekFrom::Start(contents.good_len))?;
        let mut good_len = contents.good_len;
        if good_len == 0 {
            let mut header = Vec::with_capacity(HEADER_LEN);
            header.extend_from_slice(&MARKER);
            header.extend_from_slice(&VERSION.to_le_bytes());
            header.push(K::TYPE.tag());
            file.write_all(&header)?;
            good_len = HEADER_LEN as u64;
        }
        Ok(LogWriter {
            file,
            good_len,
            version_1,
            broken: false,
            #[cfg(test)]
            fail_next_write_after: None,
            #[cfg(test)]
            fail_cut_back: false,
            key: PhantomData,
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
    pub fn append(&mut self, records: &[LogRecord<K>]) -> io::Result<()> {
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
    /// added without an error. An empty log has the 13 bytes of its header,
    /// and 12 when the file is of version 1.
    pub fn file_len(&self) -> u64 {
        self.good_len
    }

    /// Starts the log again, empty, as version 2: every record is cut off,
    /// and the file keeps its header. The next records follow the header.
    ///
    /// The store calls this at a save point, when everything the log holds
    /// is in other files. What a failed write left in the file is cut off
    /// too, so the writer takes records again after it. When the file
    /// cannot be cut, the error is returned and the writer is as it was.
    ///
    /// A file of version 1 gets the header of version 2 here, with the key
    /// type `u64`. When the header cannot be written, the error is returned
    /// and the writer refuses every list until a later `clear` works or the
    /// log is opened again. The file is a log that can be opened at every
    /// step of this.
    pub fn clear(&mut self) -> io::Result<()> {
        if self.version_1 {
            return self.clear_version_1();
        }
        self.file.set_len(HEADER_LEN as u64)?;
        self.file.seek(SeekFrom::Start(HEADER_LEN as u64))?;
        self.good_len = HEADER_LEN as u64;
        self.broken = false;
        Ok(())
    }

    /// Starts a log of version 1 again, empty, as version 2.
    ///
    /// The file is cut back to the header of version 1. The byte of the key
    /// type is added behind it first: until the version is written, that
    /// byte is the damaged end of an empty log of version 1. Then the
    /// version is written over, which changes one byte, so the file is a
    /// log of one version or the other whenever the program stops.
    fn clear_version_1(&mut self) -> io::Result<()> {
        self.file.set_len(HEADER_LEN_1 as u64)?;
        self.good_len = HEADER_LEN_1 as u64;
        self.broken = true;
        self.file.seek(SeekFrom::Start(HEADER_LEN_1 as u64))?;
        self.file.write_all(&[K::TYPE.tag()])?;
        self.file.seek(SeekFrom::Start(MARKER.len() as u64))?;
        self.file.write_all(&VERSION.to_le_bytes())?;
        self.file.seek(SeekFrom::Start(HEADER_LEN as u64))?;
        self.version_1 = false;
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
fn encode<K: Key>(record: &LogRecord<K>, bytes: &mut Vec<u8>) -> io::Result<()> {
    let (kind, key, sequence, value) = match record {
        LogRecord::Put {
            key,
            sequence,
            value,
        } => (KIND_PUT, key, *sequence, value.as_slice()),
        LogRecord::Delete { key, sequence } => (KIND_DELETE, key, *sequence, &[][..]),
    };
    // The bytes the checksum is of: the length, filled in below, and the
    // content.
    let mut checked = vec![0; 4];
    checked.push(kind);
    key.write_to(&mut checked);
    checked.extend_from_slice(&sequence.to_le_bytes());
    let length = u32::try_from(checked.len() - 4 + value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the value is too large for a log record",
        )
    })?;
    checked[..4].copy_from_slice(&length.to_le_bytes());
    checked.extend_from_slice(value);
    let checksum = crc32(&checked);
    bytes.extend_from_slice(&checked[..4]);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes.extend_from_slice(&checked[4..]);
    Ok(())
}

/// What `parse` found in the bytes of a log file.
struct Parsed<K: Key> {
    contents: LogContents<K>,
    /// Whether the file is of version 1 and its header is whole.
    version_1: bool,
}

/// Reads the bytes of a whole log file as a log of keys of the type `K`.
fn parse<K: Key>(bytes: &[u8]) -> Result<Parsed<K>, LogError> {
    // A file that ends inside its header.
    let no_header = Parsed {
        contents: LogContents {
            records: Vec::new(),
            damaged_end: true,
            good_len: 0,
        },
        version_1: false,
    };
    let marker_len = bytes.len().min(MARKER.len());
    if bytes[..marker_len] != MARKER[..marker_len] {
        return Err(LogError::BadMarker);
    }
    if bytes.len() < HEADER_LEN_1 {
        return Ok(no_header);
    }
    let version = u32_at(bytes, MARKER.len());
    let (file, header_len) = match version {
        VERSION => {
            let Some(&tag) = bytes.get(HEADER_LEN_1) else {
                return Ok(no_header);
            };
            let file = KeyType::from_tag(tag).ok_or(LogError::UnknownKeyType(tag))?;
            (file, HEADER_LEN)
        }
        VERSION_1 => (KeyType::U64, HEADER_LEN_1),
        _ => return Err(LogError::UnknownVersion(version)),
    };
    if file != K::TYPE {
        return Err(LogError::WrongKeyType {
            file,
            expected: K::TYPE,
        });
    }

    let mut records = Vec::new();
    let mut good = header_len;
    while good < bytes.len() {
        match parse_record(&bytes[good..]) {
            Some((record, len)) => {
                records.push(record);
                good += len;
            }
            None => break,
        }
    }
    Ok(Parsed {
        contents: LogContents {
            records,
            damaged_end: good < bytes.len(),
            good_len: good as u64,
        },
        version_1: version == VERSION_1,
    })
}

/// Reads the record at the start of `bytes` and returns it with the number
/// of bytes it takes, or nothing when it is cut short or damaged.
fn parse_record<K: Key>(bytes: &[u8]) -> Option<(LogRecord<K>, usize)> {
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
    if crc32(&checked) != checksum {
        return None;
    }
    let (&kind, rest) = content.split_first()?;
    let (key, key_len) = K::read_from(rest).ok()?;
    let rest = &rest[key_len..];
    let sequence = u64::from_le_bytes(rest.get(..8)?.try_into().expect("eight bytes"));
    let value = &rest[8..];
    let record = match kind {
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
        let mut writer = LogWriter::<u64>::open(path).expect("the log is created");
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
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
        assert_eq!(writer.file_len(), HEADER_LEN as u64);
        let records = small_records();
        writer.append(&records[..2]).expect("the records are added");
        assert_eq!(writer.file_len(), record_ends(&records)[1] as u64);
        writer.append(&records[2..]).expect("the records are added");
        let file_len = fs::metadata(&path).expect("the log is there").len();
        assert_eq!(writer.file_len(), file_len);
        drop(writer);
        // A log that is opened again has the length of its file.
        let writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        assert_eq!(writer.file_len(), file_len);
    }

    #[test]
    fn clear_starts_the_log_again_empty_and_new_records_follow_the_header() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
        writer
            .append(&small_records())
            .expect("the records are added");
        writer.clear().expect("the log is started again");
        assert_eq!(writer.file_len(), HEADER_LEN as u64);
        let empty = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(empty.records, []);
        assert!(!empty.damaged_end);
        assert_eq!(empty.good_len, HEADER_LEN as u64);

        let later = [put(3, 6, b"three"), delete(3, 7)];
        writer.append(&later).expect("the records are added");
        let contents = read_log::<u64>(&path).expect("the log is read");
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
        assert_eq!(
            read_log::<u64>(&path).expect("the log is read").records,
            later
        );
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

        let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
        writer.append(&records[..2]).expect("added");
        writer.append(&records[2..]).expect("added");
        writer.sync().expect("forced to disk");

        let contents = read_log::<u64>(&path).expect("the log is read");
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
        expected.extend_from_slice(&2u32.to_le_bytes());
        expected.push(1);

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
        let writer = LogWriter::<u64>::open(&path).expect("the log is created");
        writer.sync().expect("forced to disk");

        let contents = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(contents.records, Vec::new());
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, HEADER_LEN as u64);

        // Adding no record changes nothing.
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        writer.append(&[]).expect("nothing is added");
        assert_eq!(read_log::<u64>(&path).expect("the log is read"), contents);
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
            let contents = read_log::<u64>(&path).expect("a cut log is read");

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
            let contents = read_log::<u64>(&path).expect("a cut log is read");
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
                    let error = read_log::<u64>(&path).expect_err(&what);
                    assert!(matches!(error, LogError::BadMarker), "{what}");
                    continue;
                }
                if position < HEADER_LEN_1 {
                    let error = read_log::<u64>(&path).expect_err(&what);
                    assert!(matches!(error, LogError::UnknownVersion(_)), "{what}");
                    continue;
                }
                if position < HEADER_LEN {
                    // None of the changes gives the number of a key type.
                    let error = read_log::<u64>(&path).expect_err(&what);
                    assert!(matches!(error, LogError::UnknownKeyType(_)), "{what}");
                    continue;
                }
                // The records before the changed one are returned, and the
                // changed one and those after it are not.
                let before = ends.iter().filter(|end| **end <= position).count();
                let contents = read_log::<u64>(&path).expect(&what);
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
            bytes.push(KeyType::U64.tag());
            encode(&put(1, 1, b"good"), &mut bytes).expect("the record fits");
            let good_len = bytes.len();
            let mut checked = (content.len() as u32).to_le_bytes().to_vec();
            checked.extend_from_slice(&content);
            bytes.extend_from_slice(&checked[..4]);
            bytes.extend_from_slice(&crc32(&checked).to_le_bytes());
            bytes.extend_from_slice(&content);
            encode(&put(2, 2, b"after"), &mut bytes).expect("the record fits");

            let contents = parse::<u64>(&bytes).expect("the log is read").contents;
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

        assert!(matches!(read_log::<u64>(&path), Err(LogError::BadMarker)));
        // The writer refuses the file too, and leaves it as it is.
        assert!(matches!(
            LogWriter::<u64>::open(&path),
            Err(LogError::BadMarker)
        ));
        assert_eq!(fs::read(&path).expect("the file is there"), bytes);

        // A short file that is not the start of the marker is not a log.
        fs::write(&path, b"abc").expect("the file is written");
        assert!(matches!(read_log::<u64>(&path), Err(LogError::BadMarker)));
        assert!(matches!(
            LogWriter::<u64>::open(&path),
            Err(LogError::BadMarker)
        ));
        assert_eq!(fs::read(&path).expect("the file is there"), b"abc");
    }

    #[test]
    fn an_unknown_version_is_refused() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut bytes = write_log(&path, &small_records());
        bytes[8..12].copy_from_slice(&3u32.to_le_bytes());
        fs::write(&path, &bytes).expect("the file is written");

        assert!(matches!(
            read_log::<u64>(&path),
            Err(LogError::UnknownVersion(3))
        ));
        assert!(matches!(
            LogWriter::<u64>::open(&path),
            Err(LogError::UnknownVersion(3))
        ));
        assert_eq!(fs::read(&path).expect("the file is there"), bytes);
    }

    #[test]
    fn a_missing_file_cannot_be_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let error = read_log::<u64>(folder.path().join("missing")).expect_err("no file");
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

        let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        writer.append(&records[3..]).expect("added");

        let contents = read_log::<u64>(&path).expect("the log is read");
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
            assert!(read_log::<u64>(&path).expect("read").damaged_end);

            let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
            // Opening alone already cuts the damaged end off.
            let cut = read_log::<u64>(&path).expect("the log is read");
            assert_eq!(cut.records, records[..whole]);
            assert!(!cut.damaged_end);

            writer.append(&more).expect("added");
            writer.sync().expect("forced to disk");

            let mut expected = records[..whole].to_vec();
            expected.extend_from_slice(&more);
            let contents = read_log::<u64>(&path).expect("the log is read");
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
            let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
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
            let contents = read_log::<u64>(&path).expect("the log is read");
            assert_eq!(contents.records, expected, "{written} bytes written");
            assert!(!contents.damaged_end);
            let file_len = fs::metadata(&path).expect("the log is there").len();
            assert_eq!(contents.good_len, file_len);

            // Opening the log again cuts nothing off.
            drop(writer);
            LogWriter::<u64>::open(&path).expect("the log is opened");
            assert_eq!(read_log::<u64>(&path).expect("read").records, expected);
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
            let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
            writer.fail_next_write_after = Some(10);
            writer.append(&more).expect_err("the write fails");
            writer.append(&more).expect("added after the failed write");

            let mut expected = records[..whole].to_vec();
            expected.extend_from_slice(&more);
            let contents = read_log::<u64>(&path).expect("the log is read");
            assert_eq!(contents.records, expected);
            assert!(!contents.damaged_end);
        }
    }

    #[test]
    fn a_writer_that_cannot_cut_a_failed_write_off_refuses_every_later_append() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = small_records();
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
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

        let contents = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(contents.records, records);
        assert!(contents.damaged_end);

        // Opening the log again cuts the half-written record off.
        drop(writer);
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        writer.append(&[put(100, 7, b"more")]).expect("added");
        let mut expected = records.clone();
        expected.push(put(100, 7, b"more"));
        let contents = read_log::<u64>(&path).expect("the log is read");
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
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is created");
        writer.fail_next_write_after = Some(written);
        writer.fail_cut_back = true;
        writer.append(&records).expect_err("the write fails");

        let bytes = fs::read(&path).expect("the log is there");
        assert_eq!(bytes.len(), HEADER_LEN + written);
        assert_eq!(bytes[HEADER_LEN..], together[..written]);
    }

    // The key types.

    use crate::key::FloatKey;

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    /// Three keys of each of the four key types.
    fn u64_keys() -> [u64; 3] {
        [0, 7, u64::MAX]
    }

    fn i64_keys() -> [i64; 3] {
        [i64::MIN, -7, i64::MAX]
    }

    fn float_keys() -> [FloatKey; 3] {
        [float(f64::NEG_INFINITY), float(-0.5), float(1e300)]
    }

    fn text_keys() -> [String; 3] {
        [String::new(), "key".to_string(), "schlüssel 鍵".to_string()]
    }

    /// Puts and deletes of the three keys, one put with a value of no
    /// bytes.
    fn records_of<K: Key>(keys: &[K; 3]) -> Vec<LogRecord<K>> {
        let [a, b, c] = keys.clone();
        vec![
            LogRecord::Put {
                key: a.clone(),
                sequence: 1,
                value: b"first".to_vec(),
            },
            LogRecord::Put {
                key: b.clone(),
                sequence: 2,
                value: Vec::new(),
            },
            LogRecord::Delete {
                key: a,
                sequence: 3,
            },
            LogRecord::Put {
                key: c.clone(),
                sequence: 4,
                value: vec![0x00, 0xFF, 0x0D, 0x0A],
            },
            LogRecord::Delete {
                key: c,
                sequence: u64::MAX,
            },
            LogRecord::Put {
                key: b,
                sequence: 6,
                value: b"the last record".to_vec(),
            },
        ]
    }

    /// The bytes of a record with this content, laid out by hand: the
    /// length, the checksum of the length and the content, the content.
    fn record_with_content(content: &[u8]) -> Vec<u8> {
        let length = (content.len() as u32).to_le_bytes();
        let mut checked = length.to_vec();
        checked.extend_from_slice(content);
        let mut bytes = length.to_vec();
        bytes.extend_from_slice(&crc32(&checked).to_le_bytes());
        bytes.extend_from_slice(content);
        bytes
    }

    /// The header of a version 2 file with this byte for the key type.
    fn header_with_key_type(tag: u8) -> Vec<u8> {
        let mut bytes = b"PLILOGFL".to_vec();
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.push(tag);
        bytes
    }

    fn puts_and_deletes_in_several_writes_are_read_back<K: Key>(keys: [K; 3]) {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = records_of(&keys);

        let mut writer = LogWriter::<K>::open(&path).expect("the log is created");
        assert_eq!(writer.file_len(), 13);
        writer.append(&records[..1]).expect("added");
        writer.append(&records[1..4]).expect("added");
        writer.sync().expect("forced to disk");
        drop(writer);
        // The log is opened again for the last write.
        let mut writer = LogWriter::<K>::open(&path).expect("the log is opened");
        writer.append(&records[4..]).expect("added");
        writer.sync().expect("forced to disk");

        let bytes = fs::read(&path).expect("the log is there");
        assert_eq!(bytes[..13], header_with_key_type(K::TYPE.tag()));
        assert_eq!(writer.file_len(), bytes.len() as u64);

        let contents = read_log::<K>(&path).expect("the log is read");
        assert_eq!(contents.records, records);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, bytes.len() as u64);

        // The record with a value of no bytes is a put, and has one.
        assert_eq!(
            contents.records[1],
            LogRecord::Put {
                key: keys[1].clone(),
                sequence: 2,
                value: Vec::new(),
            }
        );

        // A clear starts the log again as version 2 with its key type.
        writer.clear().expect("the log is started again");
        assert_eq!(
            fs::read(&path).expect("the log is there"),
            header_with_key_type(K::TYPE.tag())
        );
        writer.append(&records[..2]).expect("added");
        let contents = read_log::<K>(&path).expect("the log is read");
        assert_eq!(contents.records, records[..2]);
    }

    #[test]
    fn puts_and_deletes_of_every_key_type_are_read_back() {
        puts_and_deletes_in_several_writes_are_read_back(u64_keys());
        puts_and_deletes_in_several_writes_are_read_back(i64_keys());
        puts_and_deletes_in_several_writes_are_read_back(float_keys());
        puts_and_deletes_in_several_writes_are_read_back(text_keys());
    }

    #[test]
    fn a_record_has_the_bytes_of_its_key_in_place_of_eight_bytes() {
        // A put and a delete of the text key "ab": the kind, the key as
        // `Key::write_to` writes it, the sequence number, the value.
        let mut put_content = vec![0u8];
        put_content.extend_from_slice(&2u32.to_le_bytes());
        put_content.extend_from_slice(b"ab");
        put_content.extend_from_slice(&3u64.to_le_bytes());
        put_content.extend_from_slice(b"value");
        let mut delete_content = vec![1u8];
        delete_content.extend_from_slice(&2u32.to_le_bytes());
        delete_content.extend_from_slice(b"ab");
        delete_content.extend_from_slice(&4u64.to_le_bytes());
        let mut expected = header_with_key_type(4);
        expected.extend_from_slice(&record_with_content(&put_content));
        expected.extend_from_slice(&record_with_content(&delete_content));

        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::<String>::open(&path).expect("the log is created");
        writer
            .append(&[
                LogRecord::Put {
                    key: "ab".to_string(),
                    sequence: 3,
                    value: b"value".to_vec(),
                },
                LogRecord::Delete {
                    key: "ab".to_string(),
                    sequence: 4,
                },
            ])
            .expect("added");
        assert_eq!(fs::read(&path).expect("the log is there"), expected);
    }

    fn a_log_cut_inside_its_last_record_loses_that_record_only<K: Key>(keys: [K; 3]) {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let records = records_of(&keys);
        let (last, before) = records.split_last().expect("records");

        let mut writer = LogWriter::<K>::open(&path).expect("the log is created");
        writer.append(before).expect("added");
        let before_len = writer.file_len() as usize;
        writer.append(std::slice::from_ref(last)).expect("added");
        drop(writer);
        let bytes = fs::read(&path).expect("the log is there");

        // The file ends at every byte of the last record, its first byte
        // included and its last byte left out.
        for len in before_len..bytes.len() {
            fs::write(&path, &bytes[..len]).expect("the log is cut");
            let contents = read_log::<K>(&path).expect("a cut log is read");
            assert_eq!(contents.records, before, "cut at {len}");
            assert_eq!(contents.good_len, before_len as u64, "cut at {len}");
            assert_eq!(contents.damaged_end, len != before_len, "cut at {len}");

            // The writer cuts the half-written record off and adds behind
            // the last whole one.
            let mut writer = LogWriter::<K>::open(&path).expect("the log is opened");
            assert_eq!(writer.file_len(), before_len as u64, "cut at {len}");
            let file_len = fs::metadata(&path).expect("the log is there").len();
            assert_eq!(file_len, before_len as u64, "cut at {len}");
            writer.append(std::slice::from_ref(last)).expect("added");
            drop(writer);
            let contents = read_log::<K>(&path).expect("the log is read");
            assert_eq!(contents.records, records, "cut at {len}");
            assert!(!contents.damaged_end, "cut at {len}");
        }
    }

    #[test]
    fn a_log_of_every_key_type_cut_inside_its_last_record_loses_that_record_only() {
        a_log_cut_inside_its_last_record_loses_that_record_only(u64_keys());
        a_log_cut_inside_its_last_record_loses_that_record_only(i64_keys());
        a_log_cut_inside_its_last_record_loses_that_record_only(float_keys());
        a_log_cut_inside_its_last_record_loses_that_record_only(text_keys());
    }

    /// The key types a log at `path` is refused as, each with the key type
    /// the error names for the file. Reading and opening must agree, and
    /// neither changes the file.
    fn refused_as<Other: Key>(path: &Path) -> Option<(KeyType, KeyType)> {
        let bytes = fs::read(path).expect("the log is there");
        let read = match read_log::<Other>(path) {
            Ok(_) => None,
            Err(LogError::WrongKeyType { file, expected }) => Some((file, expected)),
            Err(other) => panic!("expected WrongKeyType, got {other:?}"),
        };
        let opened = match LogWriter::<Other>::open(path) {
            Ok(_) => None,
            Err(LogError::WrongKeyType { file, expected }) => Some((file, expected)),
            Err(other) => panic!("expected WrongKeyType, got {other:?}"),
        };
        assert_eq!(read, opened);
        assert_eq!(fs::read(path).expect("the log is there"), bytes);
        read
    }

    /// What reading the log at `path` as each of the four key types gives:
    /// nothing for the type it is read as, and the two types of the error
    /// for the others.
    fn refused_as_each(path: &Path) -> [Option<(KeyType, KeyType)>; 4] {
        [
            refused_as::<u64>(path),
            refused_as::<i64>(path),
            refused_as::<FloatKey>(path),
            refused_as::<String>(path),
        ]
    }

    fn a_log_is_refused_as_every_other_key_type<K: Key>(keys: [K; 3]) {
        const ALL: [KeyType; 4] = [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text];
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let mut writer = LogWriter::<K>::open(&path).expect("the log is created");
        // An empty log is refused too.
        let expected = ALL.map(|other| (other != K::TYPE).then_some((K::TYPE, other)));
        assert_eq!(refused_as_each(&path), expected);
        writer.append(&records_of(&keys)).expect("added");
        assert_eq!(refused_as_each(&path), expected);
    }

    #[test]
    fn a_log_of_every_key_type_is_refused_as_every_other_key_type() {
        a_log_is_refused_as_every_other_key_type(u64_keys());
        a_log_is_refused_as_every_other_key_type(i64_keys());
        a_log_is_refused_as_every_other_key_type(float_keys());
        a_log_is_refused_as_every_other_key_type(text_keys());
    }

    #[test]
    fn the_wrong_key_type_error_names_both_types_in_one_line() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        drop(LogWriter::<String>::open(&path).expect("the log is created"));
        let error = read_log::<u64>(&path).expect_err("a log of text keys");
        assert_eq!(
            error.to_string(),
            "the log file holds keys of the type text, and keys of the type u64 were expected"
        );
        let error = LogWriter::<FloatKey>::open(&path).expect_err("a log of text keys");
        assert_eq!(
            error.to_string(),
            "the log file holds keys of the type text, and keys of the type float were expected"
        );
        for (file, expected) in [
            (KeyType::U64, KeyType::I64),
            (KeyType::I64, KeyType::Float),
            (KeyType::Float, KeyType::Text),
            (KeyType::Text, KeyType::U64),
        ] {
            let error = LogError::WrongKeyType { file, expected };
            let message = error.to_string();
            assert_eq!(
                message,
                format!(
                    "the log file holds keys of the type {}, and keys of the type {} were expected",
                    file.name(),
                    expected.name()
                )
            );
            assert_eq!(message.lines().count(), 1);
            assert!(std::error::Error::source(&error).is_none());
        }
    }

    /// Reading and opening the log at `path` as a log of `K` keys both fail
    /// with the unknown key type `tag`, and neither changes the file.
    fn assert_unknown_key_type<K: Key>(path: &Path, tag: u8) {
        let bytes = fs::read(path).expect("the log is there");
        assert!(
            matches!(read_log::<K>(path), Err(LogError::UnknownKeyType(found)) if found == tag),
            "{tag}"
        );
        assert!(
            matches!(
                LogWriter::<K>::open(path),
                Err(LogError::UnknownKeyType(found)) if found == tag
            ),
            "{tag}"
        );
        assert_eq!(fs::read(path).expect("the log is there"), bytes);
    }

    #[test]
    fn an_unknown_key_type_is_refused_as_every_key_type() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        for tag in [0u8, 5, 9, 200, u8::MAX] {
            // A header alone, and a header with a record behind it.
            let mut with_record = header_with_key_type(tag);
            encode(&put(1, 1, b"one"), &mut with_record).expect("the record fits");
            for bytes in [header_with_key_type(tag), with_record] {
                fs::write(&path, &bytes).expect("the file is written");
                assert_unknown_key_type::<u64>(&path, tag);
                assert_unknown_key_type::<i64>(&path, tag);
                assert_unknown_key_type::<FloatKey>(&path, tag);
                assert_unknown_key_type::<String>(&path, tag);
            }
        }
        let error = LogError::UnknownKeyType(200);
        assert_eq!(
            error.to_string(),
            "the log file has the unknown key type 200"
        );
        assert_eq!(error.to_string().lines().count(), 1);
        assert!(std::error::Error::source(&error).is_none());
    }

    #[test]
    fn a_version_2_file_that_ends_before_its_key_type_is_an_empty_log() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let header = header_with_key_type(4);
        fs::write(&path, &header[..12]).expect("the file is written");

        let contents = read_log::<String>(&path).expect("a cut log is read");
        assert_eq!(contents.records, Vec::new());
        assert!(contents.damaged_end);
        assert_eq!(contents.good_len, 0);

        // The writer starts the file again, with its own key type.
        let writer = LogWriter::<String>::open(&path).expect("the log is opened");
        assert_eq!(writer.file_len(), 13);
        assert_eq!(fs::read(&path).expect("the log is there"), header);
    }

    /// A log of version 1, laid out by hand after the description at the
    /// top of the file, with a put of key 7 and a delete of key 9.
    fn version_1_file() -> Vec<u8> {
        let mut bytes = b"PLILOGFL".to_vec();
        bytes.extend_from_slice(&1u32.to_le_bytes());

        let mut content = vec![0u8];
        content.extend_from_slice(&7u64.to_le_bytes());
        content.extend_from_slice(&1u64.to_le_bytes());
        content.extend_from_slice(b"seven");
        bytes.extend_from_slice(&record_with_content(&content));

        let mut content = vec![1u8];
        content.extend_from_slice(&9u64.to_le_bytes());
        content.extend_from_slice(&2u64.to_le_bytes());
        bytes.extend_from_slice(&record_with_content(&content));
        bytes
    }

    #[test]
    fn a_version_1_file_is_read_and_added_to_and_stays_version_1_until_clear() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let old = version_1_file();
        fs::write(&path, &old).expect("the file is written");
        let old_records = [put(7, 1, b"seven"), delete(9, 2)];

        let contents = read_log::<u64>(&path).expect("a version 1 log is read");
        assert_eq!(contents.records, old_records);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, old.len() as u64);

        // Opening changes nothing, and records are added as before.
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        assert_eq!(fs::read(&path).expect("the log is there"), old);
        assert_eq!(writer.file_len(), old.len() as u64);
        let more = [put(u64::MAX, 3, b""), delete(7, 4), put(8, 5, b"eight")];
        writer.append(&more[..1]).expect("added");
        writer.append(&more[1..]).expect("added");
        writer.sync().expect("forced to disk");

        // The file is the old one with the new records behind it: it is
        // still version 1, and the new records have the bytes of version 1.
        let mut expected = old.clone();
        for record in &more {
            encode(record, &mut expected).expect("the record fits");
        }
        let bytes = fs::read(&path).expect("the log is there");
        assert_eq!(bytes, expected);
        assert_eq!(bytes[8..12], 1u32.to_le_bytes());
        assert_eq!(writer.file_len(), bytes.len() as u64);

        let mut all = old_records.to_vec();
        all.extend_from_slice(&more);
        let contents = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(contents.records, all);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, bytes.len() as u64);

        // Opened once more it is still version 1, and a failed write is
        // cut back to the right place.
        drop(writer);
        let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        assert_eq!(fs::read(&path).expect("the log is there"), expected);
        writer.fail_next_write_after = Some(10);
        writer.append(&more).expect_err("the write fails");
        assert_eq!(fs::read(&path).expect("the log is there"), expected);

        // After a clear it is an empty log of version 2 of `u64` keys.
        writer.clear().expect("the log is started again");
        assert_eq!(
            fs::read(&path).expect("the log is there"),
            header_with_key_type(1)
        );
        assert_eq!(writer.file_len(), 13);
        let contents = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(contents.records, []);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, 13);

        writer.append(&more).expect("added");
        writer.clear().expect("the log is started again");
        writer.append(&more[1..]).expect("added");
        let contents = read_log::<u64>(&path).expect("the log is read");
        assert_eq!(contents.records, more[1..]);
        assert!(!contents.damaged_end);
        assert_eq!(contents.good_len, writer.file_len());
        let bytes = fs::read(&path).expect("the log is there");
        assert_eq!(bytes[..13], header_with_key_type(1));
        drop(writer);
        let writer = LogWriter::<u64>::open(&path).expect("the log is opened");
        assert_eq!(writer.file_len(), bytes.len() as u64);
    }

    #[test]
    fn a_version_1_file_with_a_damaged_end_is_cut_and_stays_version_1() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let old = version_1_file();
        // The header alone, the file cut inside its last record, and whole.
        for (len, whole) in [(12, 0), (old.len() - 3, 1), (old.len(), 2)] {
            fs::write(&path, &old[..len]).expect("the file is written");
            let old_records = [put(7, 1, b"seven"), delete(9, 2)];
            let contents = read_log::<u64>(&path).expect("a version 1 log is read");
            assert_eq!(contents.records, old_records[..whole]);

            let mut writer = LogWriter::<u64>::open(&path).expect("the log is opened");
            writer.append(&[put(3, 3, b"three")]).expect("added");
            let bytes = fs::read(&path).expect("the log is there");
            assert_eq!(bytes[..12], old[..12]);
            let mut expected = old_records[..whole].to_vec();
            expected.push(put(3, 3, b"three"));
            let contents = read_log::<u64>(&path).expect("the log is read");
            assert_eq!(contents.records, expected);
            assert!(!contents.damaged_end);
        }
    }

    #[test]
    fn a_version_1_file_is_refused_as_anything_but_u64() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("log");
        let old = version_1_file();
        // With records, and the header alone.
        for bytes in [&old[..], &old[..12]] {
            fs::write(&path, bytes).expect("the file is written");
            assert_eq!(
                refused_as_each(&path),
                [
                    None,
                    Some((KeyType::U64, KeyType::I64)),
                    Some((KeyType::U64, KeyType::Float)),
                    Some((KeyType::U64, KeyType::Text)),
                ]
            );
        }
    }

    #[test]
    fn a_record_with_a_matching_checksum_and_a_key_that_cannot_be_read_ends_the_log() {
        /// A log of `K` keys with a good record, a record with `content`
        /// and a good record behind it gives the first record only.
        fn ends_at<K: Key>(key: K, content: &[u8]) {
            let good = LogRecord::Put {
                key,
                sequence: 1,
                value: b"good".to_vec(),
            };
            let mut bytes = header_with_key_type(K::TYPE.tag());
            encode(&good, &mut bytes).expect("the record fits");
            let good_len = bytes.len();
            bytes.extend_from_slice(&record_with_content(content));
            encode(&good, &mut bytes).expect("the record fits");

            let contents = parse::<K>(&bytes).expect("the log is read").contents;
            assert_eq!(contents.records, vec![good], "{content:?}");
            assert!(contents.damaged_end, "{content:?}");
            assert_eq!(contents.good_len, good_len as u64, "{content:?}");
        }

        let sequence = 2u64.to_le_bytes();

        // Text that is not UTF-8.
        let mut not_utf8 = vec![KIND_PUT];
        not_utf8.extend_from_slice(&2u32.to_le_bytes());
        not_utf8.extend_from_slice(&[0xFF, 0xFE]);
        not_utf8.extend_from_slice(&sequence);
        ends_at("key".to_string(), &not_utf8);
        // Text whose length goes past the end of the content.
        let mut too_long = vec![KIND_DELETE];
        too_long.extend_from_slice(&100u32.to_le_bytes());
        too_long.extend_from_slice(b"short");
        too_long.extend_from_slice(&sequence);
        ends_at("key".to_string(), &too_long);
        // Text with no whole length.
        ends_at("key".to_string(), &[KIND_PUT, 1, 0]);
        // Text with no whole sequence number behind it.
        let mut no_sequence = vec![KIND_PUT];
        no_sequence.extend_from_slice(&2u32.to_le_bytes());
        no_sequence.extend_from_slice(b"ab");
        no_sequence.extend_from_slice(&sequence[..7]);
        ends_at("key".to_string(), &no_sequence);

        // The bits of a "not a number".
        let mut not_a_number = vec![KIND_PUT];
        not_a_number.extend_from_slice(&f64::NAN.to_bits().to_le_bytes());
        not_a_number.extend_from_slice(&sequence);
        ends_at(float(1.5), &not_a_number);

        // A number that is cut short, and a content of no bytes.
        ends_at(1u64, &[KIND_PUT, 1, 2, 3, 4, 5, 6, 7]);
        ends_at(-1i64, &[KIND_DELETE, 1, 2, 3, 4, 5, 6, 7]);
        ends_at(1u64, &[]);
        ends_at("key".to_string(), &[]);
    }
}
