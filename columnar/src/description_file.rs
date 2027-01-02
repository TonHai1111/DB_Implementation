//! The description file: the description of a table, written into the
//! table's folder as the file `table-description`.
//!
//! [`Table::create`](crate::Table::create) writes it once, and
//! [`Table::open`](crate::Table::open) reads it.
//!
//! # The names
//!
//! The file is written under a temporary name in the same folder,
//! `table-description.tmp`, forced to disk and closed, and then renamed to
//! `table-description`. A crash on the way can leave a file under the
//! temporary name, and never a half-written file under the real name.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLITABLE"
//! 4          the format version, u32: 1
//! 4          the number of columns, u32
//! ...        each column, in the order of the columns of the table
//! 4          the number of projections, u32
//! ...        each projection, in the order of the projections of the table
//! 4          the checksum, u32: the CRC-32 of every byte before it, the
//!            marker included
//! ```
//!
//! A name, of a column or of a projection:
//!
//! ```text
//! bytes      what
//! 4          the length of the name in bytes, u32
//! ...        the bytes of the name, in UTF-8
//! ```
//!
//! One column:
//!
//! ```text
//! bytes      what
//! ...        the name of the column
//! 1          the type of the column, u8: the number `ColumnType::tag`
//!            gives: 1 for `int`, 2 for `float`, 3 for `text`
//! ```
//!
//! One projection:
//!
//! ```text
//! bytes      what
//! ...        the name of the projection
//! 4          the number of its columns, u32
//! ...        the name of each of its columns, in their order
//! ...        the name of its indexed column
//! ```
//!
//! The checksum is the CRC-32 of the bucket file, `pli_engine::crc32`.
//!
//! A file is read only when its content keeps the rules of a description,
//! those at the top of the module `description`: a file that breaks one is
//! refused with that rule.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use pli_engine::{crc32, ColumnType};

use crate::{Description, DescriptionError, Projection, TableColumn};

/// The name of the description file in the table's folder.
pub(crate) const FILE_NAME: &str = "table-description";

/// The name the description file has while it is written.
pub(crate) const TEMPORARY_FILE_NAME: &str = "table-description.tmp";

/// The first bytes of every description file.
const MARKER: [u8; 8] = *b"PLITABLE";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

/// The bytes of the checksum.
const CHECKSUM_LEN: usize = 4;

/// Why a description file cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescriptionFileError {
    /// The file does not start with the marker of a description file.
    BadMarker,
    /// The file has this format version, which this code does not know.
    UnknownVersion(u32),
    /// The checksum of the file does not fit its bytes: the file was
    /// changed after it was written.
    ChecksumMismatch,
    /// The file ends before its content does: its end was cut off.
    Truncated,
    /// A column of the file has a type with this number, which this code
    /// does not know.
    UnknownColumnType(u8),
    /// A name in the file is not UTF-8.
    NotUtf8,
    /// The content of the file breaks a rule of a table's description.
    BadDescription(DescriptionError),
}

impl fmt::Display for DescriptionFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DescriptionFileError::BadMarker => {
                write!(f, "the file does not start with the marker PLITABLE")
            }
            DescriptionFileError::UnknownVersion(version) => {
                write!(f, "the file has the unknown format version {version}")
            }
            DescriptionFileError::ChecksumMismatch => {
                write!(f, "the checksum of the file does not fit its bytes")
            }
            DescriptionFileError::Truncated => write!(f, "the end of the file is cut off"),
            DescriptionFileError::UnknownColumnType(tag) => {
                write!(f, "a column has the unknown type with the number {tag}")
            }
            DescriptionFileError::NotUtf8 => write!(f, "a name in the file is not UTF-8"),
            DescriptionFileError::BadDescription(error) => {
                write!(f, "the file breaks a rule of a description: {error}")
            }
        }
    }
}

impl std::error::Error for DescriptionFileError {}

/// Writes the description into `folder` as the file `table-description`,
/// and forces it to disk.
///
/// The file is written under its temporary name and forced to disk, it is
/// closed, and then it is renamed to its real name. Forcing the folder to
/// disk, which makes the rename safe, is left to the caller.
pub(crate) fn write_description(folder: &Path, description: &Description) -> io::Result<()> {
    let temporary = folder.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary)?;
    file.write_all(&encode(description))?;
    file.sync_all()?;
    // The file is closed before it is renamed: Windows does not rename a
    // file that is open.
    drop(file);
    fs::rename(temporary, folder.join(FILE_NAME))
}

/// Reads the description in `folder`. Returns `None` when the folder has
/// no description file, or is not there.
pub(crate) fn read_description(folder: &Path) -> Result<Option<Description>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(decode(&bytes)?))
}

/// Adds a name to `bytes`: its length and its bytes.
fn write_name(bytes: &mut Vec<u8>, name: &str) {
    bytes.extend_from_slice(&(name.len() as u32).to_le_bytes());
    bytes.extend_from_slice(name.as_bytes());
}

/// The bytes of the file of this description.
fn encode(description: &Description) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&(description.columns().len() as u32).to_le_bytes());
    for column in description.columns() {
        write_name(&mut bytes, column.name());
        bytes.push(column.column_type().tag());
    }
    bytes.extend_from_slice(&(description.projections().len() as u32).to_le_bytes());
    for projection in description.projections() {
        write_name(&mut bytes, projection.name());
        bytes.extend_from_slice(&(projection.columns().len() as u32).to_le_bytes());
        for column in projection.columns() {
            write_name(&mut bytes, column);
        }
        write_name(&mut bytes, projection.indexed());
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The bytes of a file that are not read yet.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// The next `len` bytes.
    fn take(&mut self, len: usize) -> Result<&'a [u8], DescriptionFileError> {
        if self.0.len() < len {
            return Err(DescriptionFileError::Truncated);
        }
        let (taken, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, DescriptionFileError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, DescriptionFileError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    /// The bytes of a name: its length, and then that many bytes.
    fn name(&mut self) -> Result<&'a [u8], DescriptionFileError> {
        let len = usize::try_from(self.u32()?).map_err(|_| DescriptionFileError::Truncated)?;
        self.take(len)
    }
}

/// The description the bytes of a file hold.
fn decode(bytes: &[u8]) -> Result<Description, DescriptionFileError> {
    let mut start = Reader(bytes);
    if start.take(MARKER.len())? != MARKER {
        return Err(DescriptionFileError::BadMarker);
    }
    let version = start.u32()?;
    if version != VERSION {
        return Err(DescriptionFileError::UnknownVersion(version));
    }
    if start.0.len() < CHECKSUM_LEN {
        return Err(DescriptionFileError::Truncated);
    }

    // The checksum is the last four bytes. Everything before it is content.
    let (content, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let checksum = Reader(checksum).u32()?;
    // The checksum is checked here, before any name is read. It is judged
    // only after the content is walked, so that a file that ends too early
    // is reported as cut short.
    let sound = crc32(content) == checksum;
    // A damaged file is reported as damaged, a whole one by what cannot be
    // read in it.
    let unreadable = |error| {
        if sound {
            error
        } else {
            DescriptionFileError::ChecksumMismatch
        }
    };
    let name = |rest: &mut Reader| {
        let bytes = rest.name()?;
        match std::str::from_utf8(bytes) {
            Ok(name) => Ok(name.to_string()),
            Err(_) => Err(unreadable(DescriptionFileError::NotUtf8)),
        }
    };

    let mut rest = Reader(&content[bytes.len() - start.0.len()..]);
    let mut columns = Vec::new();
    for _ in 0..rest.u32()? {
        let name = name(&mut rest)?;
        let tag = rest.u8()?;
        let column_type = ColumnType::from_tag(tag)
            .ok_or_else(|| unreadable(DescriptionFileError::UnknownColumnType(tag)))?;
        columns.push(TableColumn::new(name, column_type));
    }
    let mut projections = Vec::new();
    for _ in 0..rest.u32()? {
        let projection = name(&mut rest)?;
        let mut its_columns = Vec::new();
        for _ in 0..rest.u32()? {
            its_columns.push(name(&mut rest)?);
        }
        let indexed = name(&mut rest)?;
        projections.push(Projection::new(projection, its_columns, indexed));
    }
    if !rest.0.is_empty() || !sound {
        return Err(DescriptionFileError::ChecksumMismatch);
    }

    // The bytes are the ones that were written. Are they a description?
    Description::new(columns, projections).map_err(DescriptionFileError::BadDescription)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The table of six columns and three projections.
    fn trips() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("vendor", ColumnType::Text),
                TableColumn::new("pickup_time", ColumnType::Int),
                TableColumn::new("distance", ColumnType::Float),
                TableColumn::new("passengers", ColumnType::Int),
                TableColumn::new("amount", ColumnType::Float),
            ],
            [
                Projection::new("by_id", ["id", "vendor", "pickup_time"], "id"),
                Projection::new("by_distance", ["distance", "passengers"], "distance"),
                Projection::new("by_amount", ["amount"], "amount"),
            ],
        )
        .expect("a description")
    }

    /// A table of one column and one projection.
    fn small() -> Description {
        Description::new(
            [TableColumn::new("ab", ColumnType::Text)],
            [Projection::new("p", ["ab"], "ab")],
        )
        .expect("a description")
    }

    /// The bytes of a file with this content: the checksum is added.
    fn with_checksum(mut content: Vec<u8>) -> Vec<u8> {
        let checksum = crc32(&content);
        content.extend_from_slice(&checksum.to_le_bytes());
        content
    }

    /// The bytes of the file of `small`, written by hand, without the
    /// checksum.
    fn small_content() -> Vec<u8> {
        let mut content = Vec::new();
        content.extend_from_slice(b"PLITABLE");
        content.extend_from_slice(&[1, 0, 0, 0]);
        // One column: "ab", text.
        content.extend_from_slice(&[1, 0, 0, 0]);
        content.extend_from_slice(&[2, 0, 0, 0]);
        content.extend_from_slice(b"ab");
        content.push(3);
        // One projection: "p", of the column "ab", indexed on "ab".
        content.extend_from_slice(&[1, 0, 0, 0]);
        content.extend_from_slice(&[1, 0, 0, 0]);
        content.extend_from_slice(b"p");
        content.extend_from_slice(&[1, 0, 0, 0]);
        content.extend_from_slice(&[2, 0, 0, 0]);
        content.extend_from_slice(b"ab");
        content.extend_from_slice(&[2, 0, 0, 0]);
        content.extend_from_slice(b"ab");
        content
    }

    #[test]
    fn the_file_has_the_bytes_of_the_format() {
        let bytes = encode(&small());
        let content = small_content();
        assert_eq!(bytes[..content.len()], content);
        // The CRC-32 of every byte before it, little-endian, at the end.
        assert_eq!(bytes[content.len()..], crc32(&content).to_le_bytes());
    }

    #[test]
    fn a_description_is_written_and_read_back() {
        for description in [small(), trips()] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            write_description(folder.path(), &description).expect("write");
            let read = read_description(folder.path()).expect("read");
            assert_eq!(read, Some(description));
        }
    }

    #[test]
    fn the_file_is_written_under_its_name_and_no_temporary_file_is_left() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A file that an earlier write left is replaced.
        fs::write(folder.path().join("table-description.tmp"), b"left").expect("write");
        write_description(folder.path(), &trips()).expect("write");
        let names: Vec<String> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, ["table-description"]);
        assert_eq!(
            fs::read(folder.path().join("table-description")).expect("read"),
            encode(&trips())
        );
    }

    #[test]
    fn a_folder_with_no_description_file_gives_none() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(read_description(folder.path()).expect("read"), None);
        let missing = folder.path().join("missing");
        assert_eq!(read_description(&missing).expect("read"), None);
    }

    #[test]
    fn a_file_cut_at_any_length_is_refused_as_cut_off() {
        let bytes = encode(&trips());
        for len in 0..bytes.len() {
            assert_eq!(
                decode(&bytes[..len]),
                Err(DescriptionFileError::Truncated),
                "cut to {len} bytes"
            );
        }
        assert_eq!(decode(&bytes), Ok(trips()));
        assert_eq!(
            DescriptionFileError::Truncated.to_string(),
            "the end of the file is cut off"
        );
    }

    #[test]
    fn a_file_with_one_byte_changed_is_refused() {
        let bytes = encode(&trips());
        for at in 0..bytes.len() {
            for bit in 0..8 {
                let mut changed = bytes.clone();
                changed[at] ^= 1 << bit;
                let error = decode(&changed).expect_err("a changed file");
                let expected: &[DescriptionFileError] = match at {
                    0..8 => &[DescriptionFileError::BadMarker],
                    8..12 => {
                        let version = u32::from_le_bytes(changed[8..12].try_into().unwrap());
                        &[DescriptionFileError::UnknownVersion(version)]
                    }
                    // A changed length can end the content too early.
                    _ => &[
                        DescriptionFileError::ChecksumMismatch,
                        DescriptionFileError::Truncated,
                    ],
                };
                assert!(expected.contains(&error), "byte {at}, bit {bit}: {error:?}");
            }
        }
    }

    #[test]
    fn a_changed_byte_of_a_name_or_of_the_checksum_is_a_wrong_checksum() {
        let bytes = encode(&small());
        // The first byte of the name of the column, and the last byte of
        // the file.
        for at in [20, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0xff;
            assert_eq!(
                decode(&changed),
                Err(DescriptionFileError::ChecksumMismatch),
                "byte {at}"
            );
        }
        assert_eq!(
            DescriptionFileError::ChecksumMismatch.to_string(),
            "the checksum of the file does not fit its bytes"
        );
    }

    #[test]
    fn bytes_after_the_content_are_a_wrong_checksum() {
        let mut content = small_content();
        content.push(0);
        assert_eq!(
            decode(&with_checksum(content)),
            Err(DescriptionFileError::ChecksumMismatch)
        );
    }

    #[test]
    fn a_wrong_marker_is_refused() {
        let mut content = small_content();
        content[..8].copy_from_slice(b"PLICOLMN");
        let error = decode(&with_checksum(content)).expect_err("a wrong marker");
        assert_eq!(error, DescriptionFileError::BadMarker);
        assert_eq!(
            error.to_string(),
            "the file does not start with the marker PLITABLE"
        );
    }

    #[test]
    fn an_unknown_version_is_refused() {
        for version in [0u32, 2, u32::MAX] {
            let mut content = small_content();
            content[8..12].copy_from_slice(&version.to_le_bytes());
            let error = decode(&with_checksum(content)).expect_err("an unknown version");
            assert_eq!(error, DescriptionFileError::UnknownVersion(version));
        }
        assert_eq!(
            DescriptionFileError::UnknownVersion(2).to_string(),
            "the file has the unknown format version 2"
        );
    }

    #[test]
    fn an_unknown_column_type_is_refused() {
        let mut content = small_content();
        // The type of the column follows its name.
        assert_eq!(content[22], 3);
        content[22] = 4;
        let error = decode(&with_checksum(content)).expect_err("an unknown type");
        assert_eq!(error, DescriptionFileError::UnknownColumnType(4));
        assert_eq!(
            error.to_string(),
            "a column has the unknown type with the number 4"
        );
    }

    #[test]
    fn a_name_that_is_not_utf8_is_refused() {
        let mut content = small_content();
        assert_eq!(&content[20..22], b"ab");
        content[20] = 0xff;
        let error = decode(&with_checksum(content)).expect_err("a name that is not UTF-8");
        assert_eq!(error, DescriptionFileError::NotUtf8);
        assert_eq!(error.to_string(), "a name in the file is not UTF-8");
    }

    #[test]
    fn a_content_that_breaks_a_rule_is_refused_with_the_rule() {
        // The name of the column is "a-", which is not a name; the
        // projection names it all the same.
        let mut content = small_content();
        for at in [21, content.len() - 1, content.len() - 7] {
            assert_eq!(content[at], b'b');
            content[at] = b'-';
        }
        let error = decode(&with_checksum(content)).expect_err("a broken rule");
        assert_eq!(
            error,
            DescriptionFileError::BadDescription(DescriptionError::BadName("a-".to_string()))
        );
        assert_eq!(
            error.to_string(),
            "the file breaks a rule of a description: \"a-\" is not a name: a name is 1 to 64 \
             characters, of ASCII letters, digits and _, and does not start with a digit"
        );

        // The indexed column is "aa", which is not a column of the
        // projection.
        let mut content = small_content();
        let last = content.len() - 1;
        content[last] = b'a';
        assert_eq!(
            decode(&with_checksum(content)),
            Err(DescriptionFileError::BadDescription(
                DescriptionError::IndexedColumnNotInProjection {
                    projection: "p".to_string(),
                    column: "aa".to_string(),
                }
            ))
        );

        // A table with no column and no projection.
        let mut content = small_content();
        content.truncate(12);
        content.extend_from_slice(&[0; 8]);
        assert_eq!(
            decode(&with_checksum(content)),
            Err(DescriptionFileError::BadDescription(
                DescriptionError::NoColumns
            ))
        );
    }

    #[test]
    fn a_damaged_file_read_from_a_folder_gives_the_error_of_the_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        write_description(folder.path(), &trips()).expect("write");
        let path = folder.path().join(FILE_NAME);
        let bytes = fs::read(&path).expect("read");
        fs::write(&path, &bytes[..bytes.len() - 1]).expect("write");
        let error = read_description(folder.path()).expect_err("a cut file");
        assert!(
            matches!(
                error,
                crate::Error::DescriptionFile(DescriptionFileError::Truncated)
            ),
            "{error:?}"
        );
    }
}
