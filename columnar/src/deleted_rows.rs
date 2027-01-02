//! The deleted rows of a table: their row numbers, written into the
//! table's folder as the file `deleted-rows`.
//!
//! A delete changes no column file. [`Table::delete_rows`] and
//! [`Table::delete`] put the number of every row they delete onto the
//! table's list of deleted rows, which the table keeps in memory, whole,
//! and every query leaves those rows out. A delete is added to the log of
//! the table before it is confirmed, and a save point writes the whole
//! list of deleted rows as this file, before it writes the table's list.
//! [`Table::open`] reads the file, and then the deletes of the log. A
//! folder with no such file has no deleted rows.
//!
//! [`Table::delete_rows`]: crate::Table::delete_rows
//! [`Table::delete`]: crate::Table::delete
//! [`Table::open`]: crate::Table::open
//!
//! # The names
//!
//! The file is written under a temporary name in the same folder,
//! `deleted-rows.tmp`, forced to disk and closed, and then renamed to
//! `deleted-rows`. So the file of the save point before is replaced as a
//! whole, and a crash on the way can leave a file under the temporary
//! name, and never a half-written file under the real name.
//! [`Table::open`] removes a file with the temporary name.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLIDELET"
//! 4          the format version, u32: 1
//! 8          the number of deleted rows, u64
//! 8 each     the row numbers of the deleted rows, u64, in ascending
//!            order, no number twice
//! 4          the checksum, u32: the CRC-32 of every byte before it, the
//!            marker included
//! ```
//!
//! The checksum is the CRC-32 of the bucket file, `pli_engine::crc32`.
//!
//! # What is checked
//!
//! A file is read only when it starts with the marker, has the version 1,
//! is as long as its number of rows says, has the checksum of its bytes,
//! and has its row numbers in ascending order, with no two equal. Each
//! has its own error, a [`DeletedRowsError`].

use std::collections::BTreeSet;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use pli_engine::crc32;

/// The name of the file in the table's folder.
pub(crate) const FILE_NAME: &str = "deleted-rows";

/// The name the file has while it is written.
pub(crate) const TEMPORARY_FILE_NAME: &str = "deleted-rows.tmp";

/// The first bytes of every file of deleted rows.
const MARKER: [u8; 8] = *b"PLIDELET";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

/// The bytes of the checksum.
const CHECKSUM_LEN: usize = 4;

/// Why the file of the deleted rows of a table cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeletedRowsError {
    /// The file does not start with the marker of a file of deleted rows.
    BadMarker,
    /// The file has this format version, which this code does not know.
    UnknownVersion(u32),
    /// The checksum of the file does not fit its bytes: the file was
    /// changed after it was written.
    ChecksumMismatch,
    /// The file ends before its content does: its end was cut off.
    Truncated,
    /// The row numbers of the file are not in ascending order, or two of
    /// them are equal.
    NotAscending {
        /// The row number that is not above the one before it.
        row: u64,
    },
}

impl fmt::Display for DeletedRowsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DeletedRowsError::BadMarker => {
                write!(f, "the file does not start with the marker PLIDELET")
            }
            DeletedRowsError::UnknownVersion(version) => {
                write!(f, "the file has the unknown format version {version}")
            }
            DeletedRowsError::ChecksumMismatch => {
                write!(f, "the checksum of the file does not fit its bytes")
            }
            DeletedRowsError::Truncated => write!(f, "the end of the file is cut off"),
            DeletedRowsError::NotAscending { row } => write!(
                f,
                "the row numbers of the file are not in ascending order: {row} is not \
                 above the number before it"
            ),
        }
    }
}

impl std::error::Error for DeletedRowsError {}

/// Writes the row numbers `rows` into `folder` as the file
/// `deleted-rows`, in place of the file that may be there, and forces it
/// to disk.
///
/// The file is written under its temporary name and forced to disk, the
/// file is closed, and then it is renamed to its real name. A file left
/// under the temporary name by a write that did not finish is replaced.
/// Forcing the folder to disk, which makes the rename safe, is left to the
/// caller.
pub(crate) fn write_deleted_rows(folder: &Path, rows: &BTreeSet<u64>) -> io::Result<()> {
    let temporary = folder.join(TEMPORARY_FILE_NAME);
    let mut file = File::create(&temporary)?;
    file.write_all(&encode(rows))?;
    file.sync_all()?;
    // The file is closed before it is renamed: Windows does not rename a
    // file that is open.
    drop(file);
    fs::rename(temporary, folder.join(FILE_NAME))
}

/// Reads the file of deleted rows in `folder`. A folder with no such file
/// has no deleted rows.
pub(crate) fn read_deleted_rows(folder: &Path) -> Result<BTreeSet<u64>, crate::Error> {
    let bytes = match fs::read(folder.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(error) => return Err(error.into()),
    };
    Ok(decode(&bytes)?)
}

/// The bytes of the file for the row numbers `rows`.
fn encode(rows: &BTreeSet<u64>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(MARKER.len() + 4 + 8 + rows.len() * 8 + CHECKSUM_LEN);
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&(rows.len() as u64).to_le_bytes());
    for row in rows {
        bytes.extend_from_slice(&row.to_le_bytes());
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The next `len` bytes of `bytes`, which are taken off its front.
fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8], DeletedRowsError> {
    if bytes.len() < len {
        return Err(DeletedRowsError::Truncated);
    }
    let (taken, rest) = bytes.split_at(len);
    *bytes = rest;
    Ok(taken)
}

fn take_u32(bytes: &mut &[u8]) -> Result<u32, DeletedRowsError> {
    let taken = take(bytes, 4)?;
    Ok(u32::from_le_bytes(taken.try_into().expect("four bytes")))
}

fn take_u64(bytes: &mut &[u8]) -> Result<u64, DeletedRowsError> {
    let taken = take(bytes, 8)?;
    Ok(u64::from_le_bytes(taken.try_into().expect("eight bytes")))
}

/// The row numbers the bytes of a file hold.
fn decode(bytes: &[u8]) -> Result<BTreeSet<u64>, DeletedRowsError> {
    let mut rest = bytes;
    if take(&mut rest, MARKER.len())? != MARKER {
        return Err(DeletedRowsError::BadMarker);
    }
    let version = take_u32(&mut rest)?;
    if version != VERSION {
        return Err(DeletedRowsError::UnknownVersion(version));
    }
    if rest.len() < CHECKSUM_LEN {
        return Err(DeletedRowsError::Truncated);
    }
    // The checksum is the last four bytes. Everything before it is
    // content.
    let (content, mut checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    let sound = crc32(content) == take_u32(&mut checksum)?;
    let mut rest = &content[MARKER.len() + 4..];
    let count = take_u64(&mut rest)?;
    // The content is walked before the checksum is judged, so that a file
    // that ends too early is reported as cut short.
    let mut numbers = Vec::new();
    for _ in 0..count {
        numbers.push(take_u64(&mut rest)?);
    }
    if !rest.is_empty() || !sound {
        return Err(DeletedRowsError::ChecksumMismatch);
    }

    // The bytes are the ones that were written. Are they in order?
    let mut rows = BTreeSet::new();
    for row in numbers {
        if rows.last().is_some_and(|last| row <= *last) {
            return Err(DeletedRowsError::NotAscending { row });
        }
        rows.insert(row);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `content` with its checksum after it.
    fn with_checksum(mut content: Vec<u8>) -> Vec<u8> {
        let checksum = crc32(&content);
        content.extend_from_slice(&checksum.to_le_bytes());
        content
    }

    /// The bytes of a file with these row numbers, in this order.
    fn file_of(rows: &[u64]) -> Vec<u8> {
        let mut content = b"PLIDELET".to_vec();
        content.extend_from_slice(&1u32.to_le_bytes());
        content.extend_from_slice(&(rows.len() as u64).to_le_bytes());
        for row in rows {
            content.extend_from_slice(&row.to_le_bytes());
        }
        with_checksum(content)
    }

    fn set(rows: &[u64]) -> BTreeSet<u64> {
        rows.iter().copied().collect()
    }

    /// Many row numbers, small and large.
    fn many() -> Vec<u64> {
        let mut rows: Vec<u64> = (1..=2000).map(|n| n * 3).collect();
        rows.extend([1 << 40, u64::MAX - 1, u64::MAX]);
        rows
    }

    #[test]
    fn the_file_has_the_bytes_of_the_format() {
        let bytes = encode(&set(&[0x0102, 3, 0x0a0b0c0d0e0f1011]));
        let mut expected = b"PLIDELET".to_vec();
        expected.extend_from_slice(&[1, 0, 0, 0]);
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        // In ascending order, each little-endian.
        expected.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[2, 1, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0x11, 0x10, 0x0f, 0x0e, 0x0d, 0x0c, 0x0b, 0x0a]);
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(bytes, expected);
        assert_eq!(bytes, file_of(&[3, 0x0102, 0x0a0b0c0d0e0f1011]));
    }

    #[test]
    fn a_file_with_no_row_and_one_with_many_are_written_and_read_back() {
        for rows in [Vec::new(), vec![7], many()] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let rows = set(&rows);
            write_deleted_rows(folder.path(), &rows).expect("write");
            assert_eq!(read_deleted_rows(folder.path()).expect("read"), rows);
            let bytes = fs::read(folder.path().join("deleted-rows")).expect("read");
            assert_eq!(bytes.len(), 8 + 4 + 8 + rows.len() * 8 + 4);
        }
    }

    #[test]
    fn the_file_is_written_under_its_name_and_no_temporary_file_is_left() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A file that a write which did not finish left is replaced.
        fs::write(folder.path().join("deleted-rows.tmp"), b"half").expect("write");
        write_deleted_rows(folder.path(), &set(&[1, 2])).expect("write");
        write_deleted_rows(folder.path(), &set(&[1, 2, 5])).expect("write");
        let names: Vec<String> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, ["deleted-rows"]);
        assert_eq!(
            fs::read(folder.path().join("deleted-rows")).expect("read"),
            file_of(&[1, 2, 5])
        );
    }

    #[test]
    fn a_folder_with_no_file_has_no_deleted_rows() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(read_deleted_rows(folder.path()).expect("read"), set(&[]));
    }

    #[test]
    fn a_file_cut_at_any_length_is_refused_as_cut_off() {
        for rows in [Vec::new(), vec![4, 9, 10]] {
            let bytes = file_of(&rows);
            for len in 0..bytes.len() {
                assert_eq!(
                    decode(&bytes[..len]),
                    Err(DeletedRowsError::Truncated),
                    "cut to {len} bytes"
                );
            }
            assert_eq!(decode(&bytes), Ok(set(&rows)));
        }
    }

    #[test]
    fn a_file_with_one_byte_changed_is_refused() {
        let bytes = file_of(&[4, 9, 10]);
        for at in 0..bytes.len() {
            let mut changed = bytes.clone();
            changed[at] ^= 0x01;
            let error = decode(&changed).expect_err("a changed byte");
            let expected = match at {
                0..=7 => DeletedRowsError::BadMarker,
                8..=11 => DeletedRowsError::UnknownVersion(u32::from_le_bytes(
                    changed[8..12].try_into().unwrap(),
                )),
                // A changed number of rows: more rows than the file has,
                // or fewer.
                12..=19 if changed[12..20] > bytes[12..20] => DeletedRowsError::Truncated,
                _ => DeletedRowsError::ChecksumMismatch,
            };
            assert_eq!(error, expected, "byte {at}");
        }
    }

    #[test]
    fn bytes_after_the_content_are_a_wrong_checksum() {
        let mut bytes = file_of(&[4, 9]);
        bytes.push(0);
        assert_eq!(decode(&bytes), Err(DeletedRowsError::ChecksumMismatch));
    }

    #[test]
    fn a_wrong_marker_and_an_unknown_version_are_refused() {
        let mut content = b"PLITLIST".to_vec();
        content.extend_from_slice(&file_of(&[1])[8..20]);
        assert_eq!(
            decode(&with_checksum(content)),
            Err(DeletedRowsError::BadMarker)
        );
        for version in [0u32, 2] {
            let mut content = b"PLIDELET".to_vec();
            content.extend_from_slice(&version.to_le_bytes());
            content.extend_from_slice(&0u64.to_le_bytes());
            assert_eq!(
                decode(&with_checksum(content)),
                Err(DeletedRowsError::UnknownVersion(version))
            );
        }
    }

    #[test]
    fn numbers_that_are_not_in_ascending_order_are_refused() {
        assert_eq!(
            decode(&file_of(&[4, 9, 7])),
            Err(DeletedRowsError::NotAscending { row: 7 })
        );
        assert_eq!(
            decode(&file_of(&[4, 4])),
            Err(DeletedRowsError::NotAscending { row: 4 })
        );
        assert_eq!(
            decode(&file_of(&[2, 1])),
            Err(DeletedRowsError::NotAscending { row: 1 })
        );
    }

    #[test]
    fn a_damaged_file_read_from_a_folder_gives_the_error_of_the_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::write(folder.path().join("deleted-rows"), b"PLIDELET").expect("write");
        let error = read_deleted_rows(folder.path()).expect_err("a cut file");
        assert!(matches!(
            error,
            crate::Error::DeletedRows(DeletedRowsError::Truncated)
        ));
        assert_eq!(
            error.to_string(),
            "the file of the deleted rows: the end of the file is cut off"
        );
    }

    #[test]
    fn every_kind_has_a_message_of_one_line() {
        let errors = [
            DeletedRowsError::BadMarker,
            DeletedRowsError::UnknownVersion(7),
            DeletedRowsError::ChecksumMismatch,
            DeletedRowsError::Truncated,
            DeletedRowsError::NotAscending { row: 3 },
        ];
        for error in errors {
            let message = error.to_string();
            assert!(!message.is_empty());
            assert!(!message.contains('\n'), "{message}");
        }
    }
}
