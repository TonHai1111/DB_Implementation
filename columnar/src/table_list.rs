//! The table's list: the state of a table at a save point, written into
//! the table's folder as the file `table-list`.
//!
//! A save point writes it, after it has written the rows that waited in
//! memory as column files: [`Table::close`](crate::Table::close) makes
//! one, and the table makes one by itself when its log has grown large.
//! [`Table::open`](crate::Table::open) reads it. With the list a table
//! knows the column files of every projection and their ranges of indexed
//! values without reading any of them, which part of the values each open
//! bucket of a projection owned, and which numbers the next row and the
//! next column file get.
//!
//! # The names
//!
//! The list is written under a temporary name in the same folder,
//! `table-list.tmp`, forced to disk and closed, and then renamed to
//! `table-list`. So the list of the save point before is replaced as a
//! whole,
//! and a crash on the way can leave a file under the temporary name, and
//! never a half-written list under the real name.
//! [`Table::open`](crate::Table::open) removes a file with the temporary
//! name.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order. A key
//! is an indexed value, as the bytes `Key::write_to` of the engine writes
//! for it: 8 bytes for an `int`, the `i64`; 8 bytes for a `float`, its
//! bits; and for a `text` its length in bytes, a `u32`, and its bytes in
//! UTF-8.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLITLIST"
//! 4          the format version, u32: 1
//! 8          the next row number, u64: the number the next row gets
//! 8          the number of the next column file, u64
//! 4          the number of projections, u32
//! ...        each projection, in the order of the projections of the
//!            description
//! 4          the checksum, u32: the CRC-32 of every byte before it, the
//!            marker included
//! ```
//!
//! One projection:
//!
//! ```text
//! bytes      what
//! 8          the number of its column files, u64
//! ...        each column file, in the order they were written
//! 8          the number of starts, u64: one fewer than open buckets
//! ...        the starts, each a key, in ascending order
//! ```
//!
//! One column file:
//!
//! ```text
//! bytes      what
//! 8          the number of the file, u64; the file is named after it
//! ...        the lowest indexed value in the file, a key
//! ...        the highest indexed value in the file, a key
//! ```
//!
//! The starts are what `OpenBuckets::starts` of the engine gives: the
//! lowest value of every open bucket but the first. The first open bucket
//! has no start, so a projection with one open bucket has none.
//!
//! The file does not say of which type the keys of a projection are: the
//! description of the table does, and the list is read with it.
//!
//! The checksum is the CRC-32 of the bucket file, `pli_engine::crc32`.
//!
//! # What is checked
//!
//! A list is read only when it fits the description of its table and can
//! be the state of one: it has as many projections as the description;
//! both next numbers are at least 1; the number of every column file is at
//! least 1 and below the number of the next column file, and no two column
//! files have the same number; the lowest value of a column file is not
//! above its highest; and the starts of a projection are in ascending
//! order, with no two equal. Each has its own error.

use std::collections::BTreeSet;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use pli_engine::{crc32, ColumnType, FloatKey, Interval, Key, KeyError};

use crate::{Description, Projection};

/// The name of the list in the table's folder.
pub(crate) const FILE_NAME: &str = "table-list";

/// The name the list has while it is written.
pub(crate) const TEMPORARY_FILE_NAME: &str = "table-list.tmp";

/// The first bytes of every table's list.
const MARKER: [u8; 8] = *b"PLITLIST";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

/// The bytes of the checksum.
const CHECKSUM_LEN: usize = 4;

/// The state of a table at a save point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableList {
    /// The row number the next row gets.
    pub(crate) next_row: u64,
    /// The number the next column file gets.
    pub(crate) next_file: u64,
    /// The projections, in the order of the description.
    pub(crate) projections: Vec<ProjectionList>,
}

/// What the list holds of one projection, with keys of the type of its
/// indexed column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProjectionList {
    Int(KeyedList<i64>),
    Float(KeyedList<FloatKey>),
    Text(KeyedList<String>),
}

/// What the list holds of one projection whose indexed column has the key
/// type `K`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyedList<K: Key> {
    /// The column files of the projection, in the order they were written:
    /// the number of each, and its lowest and highest indexed value.
    pub(crate) files: Vec<(u64, Interval<K>)>,
    /// The starts of the open buckets, as
    /// [`OpenBuckets::starts`](pli_engine::OpenBuckets::starts) gives them.
    pub(crate) starts: Vec<K>,
}

impl ProjectionList {
    /// The numbers of the column files of the projection, in the order of
    /// the list.
    pub(crate) fn file_numbers(&self) -> Vec<u64> {
        fn numbers<K: Key>(list: &KeyedList<K>) -> Vec<u64> {
            list.files.iter().map(|(number, _)| *number).collect()
        }
        match self {
            ProjectionList::Int(list) => numbers(list),
            ProjectionList::Float(list) => numbers(list),
            ProjectionList::Text(list) => numbers(list),
        }
    }
}

/// Why the list of a table cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableListError {
    /// The file does not start with the marker of a table's list.
    BadMarker,
    /// The file has this format version, which this code does not know.
    UnknownVersion(u32),
    /// The checksum of the file does not fit its bytes: the file was
    /// changed after it was written.
    ChecksumMismatch,
    /// The file ends before its content does: its end was cut off.
    Truncated,
    /// The bytes of an indexed value of the list are not a value of the
    /// type of its indexed column: text that is not UTF-8, or the bits of
    /// a "not a number".
    BadKey(KeyError),
    /// The list has another number of projections than the description of
    /// the table.
    ProjectionCount {
        /// The number of projections of the list.
        list: u32,
        /// The number of projections of the description.
        description: usize,
    },
    /// The next row number of the list is 0. The first row gets 1.
    ZeroNextRow,
    /// The number of the next column file of the list is 0. The first
    /// file gets 1.
    ZeroNextFile,
    /// The list names a column file whose number is 0, or is not below
    /// the number of the next column file.
    BadFileNumber {
        /// The number of the column file.
        file: u64,
        /// The number of the next column file.
        next: u64,
    },
    /// The list names the column file with this number twice.
    FileNamedTwice(u64),
    /// The lowest indexed value of the column file with this number is
    /// above its highest.
    LowAboveHigh {
        /// The number of the column file.
        file: u64,
    },
    /// The starts of the open buckets of the projection with this name
    /// are not in ascending order, or two of them are equal.
    StartsNotAscending {
        /// The name of the projection.
        projection: String,
    },
}

impl fmt::Display for TableListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableListError::BadMarker => {
                write!(f, "the file does not start with the marker PLITLIST")
            }
            TableListError::UnknownVersion(version) => {
                write!(f, "the file has the unknown format version {version}")
            }
            TableListError::ChecksumMismatch => {
                write!(f, "the checksum of the file does not fit its bytes")
            }
            TableListError::Truncated => write!(f, "the end of the file is cut off"),
            TableListError::BadKey(error) => {
                write!(f, "an indexed value of the list cannot be read: {error}")
            }
            TableListError::ProjectionCount { list, description } => write!(
                f,
                "the list has {list} projections, and the description of the table has \
                 {description}"
            ),
            TableListError::ZeroNextRow => write!(f, "the next row number of the list is 0"),
            TableListError::ZeroNextFile => {
                write!(f, "the number of the next column file of the list is 0")
            }
            TableListError::BadFileNumber { file, next } => write!(
                f,
                "the list names a column file with the number {file}, which is not \
                 from 1 to below {next}, the number of the next column file"
            ),
            TableListError::FileNamedTwice(file) => {
                write!(
                    f,
                    "the list names the column file with the number {file} twice"
                )
            }
            TableListError::LowAboveHigh { file } => write!(
                f,
                "the lowest value of the column file with the number {file} is above its highest"
            ),
            TableListError::StartsNotAscending { projection } => write!(
                f,
                "the starts of the open buckets of the projection {projection:?} are not in \
                 ascending order"
            ),
        }
    }
}

impl std::error::Error for TableListError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TableListError::BadKey(error) => Some(error),
            _ => None,
        }
    }
}

/// The type of the indexed column of the projection `projection` of a
/// table with the description `description`.
pub(crate) fn indexed_type(description: &Description, projection: &Projection) -> ColumnType {
    description
        .columns()
        .iter()
        .find(|column| column.name() == projection.indexed())
        .expect("a projection names columns of its table")
        .column_type()
}

/// Writes the list into `folder` as the file `table-list`, in place of the
/// list that may be there, and forces it to disk.
///
/// The list is written under its temporary name and forced to disk, the
/// file is closed, and then it is renamed to its real name. A file left
/// under the temporary name by a write that did not finish is replaced.
/// Forcing the folder to disk, which makes the rename safe, is left to the
/// caller.
pub(crate) fn write_table_list(folder: &Path, list: &TableList) -> io::Result<()> {
    let temporary = folder.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary)?;
    file.write_all(&encode(list))?;
    file.sync_all()?;
    // The file is closed before it is renamed: Windows does not rename a
    // file that is open.
    drop(file);
    fs::rename(temporary, folder.join(FILE_NAME))
}

/// Reads the list in `folder`, as the list of a table with the description
/// `description`. Returns `None` when the folder has no list.
pub(crate) fn read_table_list(
    folder: &Path,
    description: &Description,
) -> Result<Option<TableList>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(decode(&bytes, description)?))
}

/// Adds what the list holds of one projection to `bytes`.
fn encode_keyed<K: Key>(bytes: &mut Vec<u8>, list: &KeyedList<K>) {
    bytes.extend_from_slice(&(list.files.len() as u64).to_le_bytes());
    for (number, interval) in &list.files {
        bytes.extend_from_slice(&number.to_le_bytes());
        interval.low().write_to(bytes);
        interval.high().write_to(bytes);
    }
    bytes.extend_from_slice(&(list.starts.len() as u64).to_le_bytes());
    for start in &list.starts {
        start.write_to(bytes);
    }
}

/// The bytes of the file of this list.
fn encode(list: &TableList) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&list.next_row.to_le_bytes());
    bytes.extend_from_slice(&list.next_file.to_le_bytes());
    bytes.extend_from_slice(&(list.projections.len() as u32).to_le_bytes());
    for projection in &list.projections {
        match projection {
            ProjectionList::Int(list) => encode_keyed(&mut bytes, list),
            ProjectionList::Float(list) => encode_keyed(&mut bytes, list),
            ProjectionList::Text(list) => encode_keyed(&mut bytes, list),
        }
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The bytes of a file that are not read yet.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// The next `len` bytes.
    fn take(&mut self, len: usize) -> Result<&'a [u8], TableListError> {
        if self.0.len() < len {
            return Err(TableListError::Truncated);
        }
        let (taken, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(taken)
    }

    fn u32(&mut self) -> Result<u32, TableListError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, TableListError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }

    /// The next key. `sound` says whether the checksum of the file fits:
    /// a damaged file is reported as damaged, a whole one by the key that
    /// cannot be read.
    fn key<K: Key>(&mut self, sound: bool) -> Result<K, TableListError> {
        match K::read_from(self.0) {
            Ok((key, len)) => {
                self.0 = &self.0[len..];
                Ok(key)
            }
            Err(KeyError::Truncated) => Err(TableListError::Truncated),
            Err(error) if sound => Err(TableListError::BadKey(error)),
            Err(_) => Err(TableListError::ChecksumMismatch),
        }
    }
}

/// One projection as its bytes say it, before it is checked.
struct ReadKeyed<K: Key> {
    files: Vec<(u64, K, K)>,
    starts: Vec<K>,
}

/// One projection as its bytes say it, whatever its key type.
enum ReadProjection {
    Int(ReadKeyed<i64>),
    Float(ReadKeyed<FloatKey>),
    Text(ReadKeyed<String>),
}

/// Reads what the list holds of one projection.
fn read_keyed<K: Key>(rest: &mut Reader, sound: bool) -> Result<ReadKeyed<K>, TableListError> {
    let mut files = Vec::new();
    for _ in 0..rest.u64()? {
        files.push((rest.u64()?, rest.key(sound)?, rest.key(sound)?));
    }
    let mut starts = Vec::new();
    for _ in 0..rest.u64()? {
        starts.push(rest.key(sound)?);
    }
    Ok(ReadKeyed { files, starts })
}

/// What can be wrong with the numbers of the list.
struct Numbers {
    /// The number of the next column file.
    next_file: u64,
    /// The numbers of the column files that were checked.
    seen: BTreeSet<u64>,
}

/// Checks one projection that was read: see the top of this module.
fn check_keyed<K: Key>(
    read: ReadKeyed<K>,
    projection: &Projection,
    numbers: &mut Numbers,
) -> Result<KeyedList<K>, TableListError> {
    let mut files = Vec::with_capacity(read.files.len());
    for (file, low, high) in read.files {
        if file == 0 || file >= numbers.next_file {
            return Err(TableListError::BadFileNumber {
                file,
                next: numbers.next_file,
            });
        }
        if !numbers.seen.insert(file) {
            return Err(TableListError::FileNamedTwice(file));
        }
        let interval = Interval::new(low, high).ok_or(TableListError::LowAboveHigh { file })?;
        files.push((file, interval));
    }
    if read.starts.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(TableListError::StartsNotAscending {
            projection: projection.name().to_string(),
        });
    }
    Ok(KeyedList {
        files,
        starts: read.starts,
    })
}

/// The list the bytes of a file hold, read as the list of a table with
/// the description `description`.
fn decode(bytes: &[u8], description: &Description) -> Result<TableList, TableListError> {
    let mut start = Reader(bytes);
    if start.take(MARKER.len())? != MARKER {
        return Err(TableListError::BadMarker);
    }
    let version = start.u32()?;
    if version != VERSION {
        return Err(TableListError::UnknownVersion(version));
    }
    if start.0.len() < CHECKSUM_LEN {
        return Err(TableListError::Truncated);
    }

    // The checksum is the last four bytes. Everything before it is content.
    let (content, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let checksum = Reader(checksum).u32()?;
    // The checksum is checked here, before any key is read. It is judged
    // only after the content is walked, so that a file that ends too early
    // is reported as cut short.
    let sound = crc32(content) == checksum;

    let mut rest = Reader(&content[bytes.len() - start.0.len()..]);
    let next_row = rest.u64()?;
    let next_file = rest.u64()?;
    let count = rest.u32()?;
    let projections = description.projections();
    if sound && count as usize != projections.len() {
        // The keys of the list cannot be read without the types the
        // description gives them.
        return Err(TableListError::ProjectionCount {
            list: count,
            description: projections.len(),
        });
    }
    let mut read = Vec::new();
    for projection in projections.iter().take(count as usize) {
        read.push(match indexed_type(description, projection) {
            ColumnType::Int => ReadProjection::Int(read_keyed(&mut rest, sound)?),
            ColumnType::Float => ReadProjection::Float(read_keyed(&mut rest, sound)?),
            ColumnType::Text => ReadProjection::Text(read_keyed(&mut rest, sound)?),
        });
    }
    if !rest.0.is_empty() || !sound {
        return Err(TableListError::ChecksumMismatch);
    }

    // The bytes are the ones that were written. Are they a table's state?
    if next_row == 0 {
        return Err(TableListError::ZeroNextRow);
    }
    if next_file == 0 {
        return Err(TableListError::ZeroNextFile);
    }
    let mut numbers = Numbers {
        next_file,
        seen: BTreeSet::new(),
    };
    let mut checked = Vec::with_capacity(read.len());
    for (one, projection) in read.into_iter().zip(projections) {
        checked.push(match one {
            ReadProjection::Int(read) => {
                ProjectionList::Int(check_keyed(read, projection, &mut numbers)?)
            }
            ReadProjection::Float(read) => {
                ProjectionList::Float(check_keyed(read, projection, &mut numbers)?)
            }
            ReadProjection::Text(read) => {
                ProjectionList::Text(check_keyed(read, projection, &mut numbers)?)
            }
        });
    }
    Ok(TableList {
        next_row,
        next_file,
        projections: checked,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TableColumn;

    /// A table with a projection indexed on an `int`, one on a `float` and
    /// one on a `text` column.
    fn typed() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("name", ColumnType::Text),
                TableColumn::new("price", ColumnType::Float),
            ],
            [
                Projection::new("by_id", ["id"], "id"),
                Projection::new("by_price", ["price"], "price"),
                Projection::new("by_name", ["name"], "name"),
            ],
        )
        .expect("a description")
    }

    /// A table of one projection, indexed on an `int`.
    fn small() -> Description {
        Description::new(
            [TableColumn::new("id", ColumnType::Int)],
            [Projection::new("p", ["id"], "id")],
        )
        .expect("a description")
    }

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    fn interval<K: Key>(low: K, high: K) -> Interval<K> {
        Interval::new(low, high).expect("an interval")
    }

    /// A list of `typed` with no column file and one open bucket in every
    /// projection: that of a table with no row in a file.
    fn no_files() -> TableList {
        TableList {
            next_row: 1,
            next_file: 1,
            projections: vec![
                ProjectionList::Int(KeyedList {
                    files: Vec::new(),
                    starts: Vec::new(),
                }),
                ProjectionList::Float(KeyedList {
                    files: Vec::new(),
                    starts: Vec::new(),
                }),
                ProjectionList::Text(KeyedList {
                    files: Vec::new(),
                    starts: Vec::new(),
                }),
            ],
        }
    }

    /// A list of `typed` with several column files and starts in every
    /// projection.
    fn several_files() -> TableList {
        TableList {
            next_row: 41,
            next_file: 9,
            projections: vec![
                ProjectionList::Int(KeyedList {
                    files: vec![
                        (1, interval(i64::MIN, -3)),
                        (4, interval(5, 5)),
                        (7, interval(-2, i64::MAX)),
                    ],
                    starts: vec![-10, 0, 25],
                }),
                ProjectionList::Float(KeyedList {
                    files: vec![
                        (2, interval(float(f64::NEG_INFINITY), float(-0.5))),
                        (5, interval(float(0.0), float(f64::INFINITY))),
                    ],
                    starts: vec![float(-1.5), float(2.25)],
                }),
                ProjectionList::Text(KeyedList {
                    files: vec![
                        (3, interval(String::new(), "m".to_string())),
                        (6, interval("n".to_string(), "zürich".to_string())),
                        (8, interval("a".to_string(), "a".to_string())),
                    ],
                    starts: vec!["b".to_string(), "bb".to_string(), "x".to_string()],
                }),
            ],
        }
    }

    /// A list of `small`: two column files and two starts.
    fn small_list() -> TableList {
        TableList {
            next_row: 7,
            next_file: 4,
            projections: vec![ProjectionList::Int(KeyedList {
                files: vec![(1, interval(1, 3)), (3, interval(2, 9))],
                starts: vec![4, 6],
            })],
        }
    }

    /// The bytes of a file with this content: the checksum is added.
    fn with_checksum(mut content: Vec<u8>) -> Vec<u8> {
        let checksum = crc32(&content);
        content.extend_from_slice(&checksum.to_le_bytes());
        content
    }

    /// The bytes of the file of `small_list`, written by hand, without the
    /// checksum.
    fn small_content() -> Vec<u8> {
        let mut content = Vec::new();
        content.extend_from_slice(b"PLITLIST");
        content.extend_from_slice(&[1, 0, 0, 0]);
        // The next row number and the number of the next column file.
        content.extend_from_slice(&[7, 0, 0, 0, 0, 0, 0, 0]);
        content.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        // One projection.
        content.extend_from_slice(&[1, 0, 0, 0]);
        // Two column files: 1 from 1 to 3, and 3 from 2 to 9.
        content.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        for number in [1u8, 1, 3, 3, 2, 9] {
            content.extend_from_slice(&[number, 0, 0, 0, 0, 0, 0, 0]);
        }
        // Two starts: 4 and 6.
        content.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        content.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0]);
        content.extend_from_slice(&[6, 0, 0, 0, 0, 0, 0, 0]);
        content
    }

    /// Where the parts of `small_content` start.
    const NEXT_ROW_AT: usize = 12;
    const NEXT_FILE_AT: usize = 20;
    const PROJECTIONS_AT: usize = 28;
    const FIRST_FILE_AT: usize = 40;
    const SECOND_FILE_AT: usize = 64;
    const STARTS_AT: usize = 96;

    #[test]
    fn the_file_has_the_bytes_of_the_format() {
        let bytes = encode(&small_list());
        let content = small_content();
        assert_eq!(bytes[..content.len()], content);
        // The CRC-32 of every byte before it, little-endian, at the end.
        assert_eq!(bytes[content.len()..], crc32(&content).to_le_bytes());
        assert_eq!(decode(&bytes, &small()), Ok(small_list()));
    }

    #[test]
    fn a_key_of_each_type_is_the_bytes_the_engine_writes() {
        let list = TableList {
            next_row: 2,
            next_file: 4,
            projections: vec![
                ProjectionList::Int(KeyedList {
                    files: vec![(1, interval(-2, 258))],
                    starts: Vec::new(),
                }),
                ProjectionList::Float(KeyedList {
                    files: vec![(2, interval(float(-1.5), float(1.5)))],
                    starts: Vec::new(),
                }),
                ProjectionList::Text(KeyedList {
                    files: vec![(3, interval("a".to_string(), "bc".to_string()))],
                    starts: Vec::new(),
                }),
            ],
        };
        let mut content = Vec::new();
        content.extend_from_slice(b"PLITLIST");
        content.extend_from_slice(&1u32.to_le_bytes());
        content.extend_from_slice(&2u64.to_le_bytes());
        content.extend_from_slice(&4u64.to_le_bytes());
        content.extend_from_slice(&3u32.to_le_bytes());
        // One file and no start, three times.
        content.extend_from_slice(&1u64.to_le_bytes());
        content.extend_from_slice(&1u64.to_le_bytes());
        (-2i64).write_to(&mut content);
        258i64.write_to(&mut content);
        content.extend_from_slice(&0u64.to_le_bytes());
        content.extend_from_slice(&1u64.to_le_bytes());
        content.extend_from_slice(&2u64.to_le_bytes());
        float(-1.5).write_to(&mut content);
        float(1.5).write_to(&mut content);
        content.extend_from_slice(&0u64.to_le_bytes());
        content.extend_from_slice(&1u64.to_le_bytes());
        content.extend_from_slice(&3u64.to_le_bytes());
        "a".to_string().write_to(&mut content);
        "bc".to_string().write_to(&mut content);
        content.extend_from_slice(&0u64.to_le_bytes());
        assert_eq!(encode(&list), with_checksum(content));
    }

    #[test]
    fn a_list_is_written_and_read_back() {
        for list in [no_files(), several_files()] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            write_table_list(folder.path(), &list).expect("write");
            let read = read_table_list(folder.path(), &typed()).expect("read");
            assert_eq!(read, Some(list));
        }
        let folder = tempfile::tempdir().expect("a temporary folder");
        write_table_list(folder.path(), &small_list()).expect("write");
        let read = read_table_list(folder.path(), &small()).expect("read");
        assert_eq!(read, Some(small_list()));
    }

    #[test]
    fn the_numbers_of_the_files_of_a_projection_are_in_the_order_of_the_list() {
        let numbers: Vec<Vec<u64>> = several_files()
            .projections
            .iter()
            .map(ProjectionList::file_numbers)
            .collect();
        assert_eq!(numbers, [vec![1, 4, 7], vec![2, 5], vec![3, 6, 8]]);
    }

    #[test]
    fn the_list_is_written_under_its_name_and_no_temporary_file_is_left() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A file that an earlier write left is replaced, and so is the
        // list of an earlier close.
        fs::write(folder.path().join("table-list.tmp"), b"left").expect("write");
        write_table_list(folder.path(), &no_files()).expect("write");
        write_table_list(folder.path(), &several_files()).expect("write");
        let names: Vec<String> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, ["table-list"]);
        assert_eq!(
            fs::read(folder.path().join("table-list")).expect("read"),
            encode(&several_files())
        );
    }

    #[test]
    fn a_folder_with_no_list_gives_none() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(
            read_table_list(folder.path(), &typed()).expect("read"),
            None
        );
    }

    #[test]
    fn a_list_cut_at_any_length_is_refused_as_cut_off() {
        for (list, description) in [
            (several_files(), typed()),
            (no_files(), typed()),
            (small_list(), small()),
        ] {
            let bytes = encode(&list);
            for len in 0..bytes.len() {
                assert_eq!(
                    decode(&bytes[..len], &description),
                    Err(TableListError::Truncated),
                    "cut to {len} bytes"
                );
            }
            assert_eq!(decode(&bytes, &description), Ok(list));
        }
        assert_eq!(
            TableListError::Truncated.to_string(),
            "the end of the file is cut off"
        );
    }

    #[test]
    fn a_list_with_one_byte_changed_is_refused() {
        let bytes = encode(&several_files());
        for at in 0..bytes.len() {
            for bit in 0..8 {
                let mut changed = bytes.clone();
                changed[at] ^= 1 << bit;
                let error = decode(&changed, &typed()).expect_err("a changed file");
                let expected: &[TableListError] = match at {
                    0..8 => &[TableListError::BadMarker],
                    8..12 => {
                        let version = u32::from_le_bytes(changed[8..12].try_into().unwrap());
                        &[TableListError::UnknownVersion(version)]
                    }
                    // A changed count or length can end the content too
                    // early.
                    _ => &[TableListError::ChecksumMismatch, TableListError::Truncated],
                };
                assert!(expected.contains(&error), "byte {at}, bit {bit}: {error:?}");
            }
        }
    }

    #[test]
    fn a_changed_byte_of_a_number_or_of_the_checksum_is_a_wrong_checksum() {
        let bytes = encode(&small_list());
        for at in [NEXT_ROW_AT, FIRST_FILE_AT + 8, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0xff;
            assert_eq!(
                decode(&changed, &small()),
                Err(TableListError::ChecksumMismatch),
                "byte {at}"
            );
        }
        assert_eq!(
            TableListError::ChecksumMismatch.to_string(),
            "the checksum of the file does not fit its bytes"
        );
    }

    #[test]
    fn bytes_after_the_content_are_a_wrong_checksum() {
        let mut content = small_content();
        content.push(0);
        assert_eq!(
            decode(&with_checksum(content), &small()),
            Err(TableListError::ChecksumMismatch)
        );
    }

    #[test]
    fn a_wrong_marker_is_refused() {
        let mut content = small_content();
        content[..8].copy_from_slice(b"PLITABLE");
        let error = decode(&with_checksum(content), &small()).expect_err("a wrong marker");
        assert_eq!(error, TableListError::BadMarker);
        assert_eq!(
            error.to_string(),
            "the file does not start with the marker PLITLIST"
        );
    }

    #[test]
    fn an_unknown_version_is_refused() {
        for version in [0u32, 2, u32::MAX] {
            let mut content = small_content();
            content[8..12].copy_from_slice(&version.to_le_bytes());
            let error = decode(&with_checksum(content), &small()).expect_err("a version");
            assert_eq!(error, TableListError::UnknownVersion(version));
        }
        assert_eq!(
            TableListError::UnknownVersion(2).to_string(),
            "the file has the unknown format version 2"
        );
    }

    #[test]
    fn a_list_with_another_number_of_projections_is_refused() {
        // A list of one projection for a table of three, and the other
        // way round.
        let error = decode(&encode(&small_list()), &typed()).expect_err("one projection");
        assert_eq!(
            error,
            TableListError::ProjectionCount {
                list: 1,
                description: 3
            }
        );
        assert_eq!(
            error.to_string(),
            "the list has 1 projections, and the description of the table has 3"
        );
        for list in [no_files(), several_files()] {
            assert_eq!(
                decode(&encode(&list), &small()),
                Err(TableListError::ProjectionCount {
                    list: 3,
                    description: 1
                })
            );
        }
        let mut content = small_content();
        content[PROJECTIONS_AT] = 0;
        content.truncate(PROJECTIONS_AT + 4);
        assert_eq!(
            decode(&with_checksum(content), &small()),
            Err(TableListError::ProjectionCount {
                list: 0,
                description: 1
            })
        );
    }

    #[test]
    fn a_lowest_value_above_a_highest_is_refused() {
        let mut content = small_content();
        // The second file: from 2 to 9. Its lowest value becomes 10.
        assert_eq!(content[SECOND_FILE_AT + 8], 2);
        content[SECOND_FILE_AT + 8] = 10;
        let error = decode(&with_checksum(content), &small()).expect_err("low above high");
        assert_eq!(error, TableListError::LowAboveHigh { file: 3 });
        assert_eq!(
            error.to_string(),
            "the lowest value of the column file with the number 3 is above its highest"
        );
    }

    #[test]
    fn starts_that_are_not_in_ascending_order_are_refused() {
        // The starts 4 and 6: the second below the first, and equal to it.
        for second in [3, 4] {
            let mut content = small_content();
            assert_eq!(content[STARTS_AT + 8], 6);
            content[STARTS_AT + 8] = second;
            let error = decode(&with_checksum(content), &small()).expect_err("the starts");
            assert_eq!(
                error,
                TableListError::StartsNotAscending {
                    projection: "p".to_string()
                }
            );
            assert_eq!(
                error.to_string(),
                "the starts of the open buckets of the projection \"p\" are not in ascending order"
            );
        }
    }

    #[test]
    fn a_next_number_of_0_is_refused() {
        let mut content = small_content();
        content[NEXT_ROW_AT] = 0;
        let error = decode(&with_checksum(content), &small()).expect_err("no next row");
        assert_eq!(error, TableListError::ZeroNextRow);
        assert_eq!(error.to_string(), "the next row number of the list is 0");

        let mut content = small_content();
        content[NEXT_FILE_AT] = 0;
        let error = decode(&with_checksum(content), &small()).expect_err("no next file");
        assert_eq!(error, TableListError::ZeroNextFile);
        assert_eq!(
            error.to_string(),
            "the number of the next column file of the list is 0"
        );
    }

    #[test]
    fn a_file_number_of_0_or_not_below_the_next_is_refused() {
        for number in [0, 4, 5, 255] {
            let mut content = small_content();
            assert_eq!(content[SECOND_FILE_AT], 3);
            content[SECOND_FILE_AT] = number;
            let error = decode(&with_checksum(content), &small()).expect_err("a number");
            assert_eq!(
                error,
                TableListError::BadFileNumber {
                    file: u64::from(number),
                    next: 4
                }
            );
        }
        assert_eq!(
            TableListError::BadFileNumber { file: 5, next: 4 }.to_string(),
            "the list names a column file with the number 5, which is not from 1 to below 4, \
             the number of the next column file"
        );
    }

    #[test]
    fn a_file_that_is_named_twice_is_refused() {
        let mut content = small_content();
        content[SECOND_FILE_AT] = 1;
        let error = decode(&with_checksum(content), &small()).expect_err("twice");
        assert_eq!(error, TableListError::FileNamedTwice(1));
        assert_eq!(
            error.to_string(),
            "the list names the column file with the number 1 twice"
        );

        // In two projections too.
        let mut list = several_files();
        let ProjectionList::Float(by_price) = &mut list.projections[1] else {
            panic!("a float projection");
        };
        by_price.files[0].0 = 7;
        assert_eq!(
            decode(&encode(&list), &typed()),
            Err(TableListError::FileNamedTwice(7))
        );
    }

    #[test]
    fn a_value_that_is_no_value_of_its_column_is_refused() {
        // A list of an `int` projection read for a `float` one: the bits
        // of the lowest value of its first file are a "not a number".
        let floats = Description::new(
            [TableColumn::new("price", ColumnType::Float)],
            [Projection::new("p", ["price"], "price")],
        )
        .expect("a description");
        let mut content = small_content();
        let not_a_number = f64::NAN.to_bits().to_le_bytes();
        content[FIRST_FILE_AT + 8..FIRST_FILE_AT + 16].copy_from_slice(&not_a_number);
        let error = decode(&with_checksum(content), &floats).expect_err("not a number");
        assert_eq!(error, TableListError::BadKey(KeyError::NotANumber));
        assert_eq!(
            error.to_string(),
            format!(
                "an indexed value of the list cannot be read: {}",
                KeyError::NotANumber
            )
        );
    }

    #[test]
    fn a_damaged_list_read_from_a_folder_gives_the_error_of_the_list() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        write_table_list(folder.path(), &several_files()).expect("write");
        let path = folder.path().join(FILE_NAME);
        let bytes = fs::read(&path).expect("read");
        fs::write(&path, &bytes[..bytes.len() - 1]).expect("write");
        let error = read_table_list(folder.path(), &typed()).expect_err("a cut file");
        assert!(
            matches!(error, crate::Error::TableList(TableListError::Truncated)),
            "{error:?}"
        );
    }
}
