//! The column file: the rows of one bucket of a projection of a table,
//! written to disk column by column, and read back one column at a time.
//!
//! It is the second kind of bucket file, next to the one of the key-value
//! store in the module `bucket_file`, and it has a marker of its own. All
//! values of one column are together in the file, then those of the next
//! column. A directory at the start says where each column is, so a reader
//! that needs two columns of twenty-nine reads those two and no other.
//!
//! A column file is written once and never changed. [`write_column_file`]
//! refuses to write over a file that is already there.
//!
//! The file holds the row numbers of its rows and the columns, each a
//! [`Column`]. It does not know which column is the indexed one, and it
//! holds no key range: the table keeps both.
//!
//! # The names
//!
//! The caller chooses the name of a column file. While the file is written
//! it has a temporary name in the same folder: its name with `.tmp` at the
//! end. When the file is complete it is closed and renamed to its real name,
//! as a bucket file is. A crash or a failure on the way can leave a file
//! under the temporary name, and never a half-written file under the real
//! name. A later write of the same file replaces what was left.
//!
//! # The file format, version 1
//!
//! Every number has a fixed size and is in little-endian byte order. The
//! file is a header, a directory, and then the parts: the row numbers, and
//! one part for each column.
//!
//! ```text
//! bytes      what
//! 8          the marker: the ASCII text "PLICOLMN"
//! 4          the format version, u32: 1
//! 8          the number of rows, u64
//! 4          the number of columns, u32
//! 21         the directory line of the row numbers
//! 21 each    the directory line of each column, in the order of the columns
//! 4          the checksum of the header, u32: the CRC-32 of every byte
//!            before it, the marker included
//! ...        the part of the row numbers
//! ...        the part of each column, in the order of the columns
//! ```
//!
//! One line of the directory:
//!
//! ```text
//! bytes      what
//! 1          the type, u8: 0 in the line of the row numbers, and in the
//!            line of a column the number `ColumnType::tag` gives: 1 for
//!            `int`, 2 for `float`, 3 for `text`
//! 8          where the part starts, u64: the number of bytes of the file
//!            before it
//! 8          the length of the part in bytes, u64
//! 4          the checksum of the part, u32: the CRC-32 of its bytes
//! ```
//!
//! The part of the row numbers is the row number of every row, a `u64`
//! each, 8 bytes, in the order of the rows.
//!
//! The part of a column:
//!
//! ```text
//! bytes      what
//! 1          whether the column has missing values, u8: 0 when every row
//!            has a value, 1 when at least one row has none
//! ...        only when the byte before is 1: one bit for each row, 1 when
//!            the row has a value and 0 when it has none. The bit of the
//!            row r is the bit r % 8 of the byte r / 8, the lowest bit
//!            first. There are as many bytes as the rows need, and the
//!            bits after the last row are 0.
//! ...        the values of the rows that have one, in the order of the
//!            rows. A row with no value takes no bytes here.
//! ```
//!
//! The values of an `int` column are 8 bytes each, an `i64`. The values of
//! a `float` column are 8 bytes each: the bits of the `f64` (`to_bits`), a
//! `u64`, so every value comes back with the bits it had. The values of a
//! `text` column are in two runs: first the length in bytes of every text,
//! a `u32` each, and then the bytes of all texts in UTF-8, one text after
//! the other with nothing between them.
//!
//! The checksum is the CRC-32 of the bucket file, [`crc32`]. The header
//! with the directory has one, and every part has its own in the
//! directory, so a damaged part is found when that part is read and the
//! other parts are still read.

use std::fmt;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::bucket_file::{crc32, BUCKET_FILE_TEMPORARY_SUFFIX};
use crate::column::{bitmap_len, Column, ColumnType, Values};

/// The first bytes of every column file.
const MARKER: [u8; 8] = *b"PLICOLMN";

/// The format version this code writes and reads.
const VERSION: u32 = 1;

/// What follows the name of a column file in its temporary name: the file
/// `columns` is written as `columns.tmp` and then renamed. It is the suffix
/// of the bucket file.
pub const COLUMN_FILE_TEMPORARY_SUFFIX: &str = BUCKET_FILE_TEMPORARY_SUFFIX;

/// The bytes before the directory: the marker, the format version, the
/// number of rows and the number of columns.
const START_LEN: usize = MARKER.len() + 4 + 8 + 4;

/// The bytes of one line of the directory.
const LINE_LEN: usize = 1 + 8 + 8 + 4;

/// The bytes of a checksum.
const CHECKSUM_LEN: usize = 4;

/// The type in the directory line of the row numbers.
const ROW_NUMBERS_TAG: u8 = 0;

/// A part of a column file that has a checksum of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnFilePart {
    /// The header with the directory.
    Header,
    /// The row numbers.
    RowNumbers,
    /// The column at this position: 0 is the first column of the file.
    Column(usize),
}

impl fmt::Display for ColumnFilePart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ColumnFilePart::Header => write!(f, "the header"),
            ColumnFilePart::RowNumbers => write!(f, "the row numbers"),
            ColumnFilePart::Column(position) => write!(f, "the column at position {position}"),
        }
    }
}

/// Why a column file, or a part of it, could not be read.
#[derive(Debug)]
pub enum ColumnFileError {
    /// The file cannot be read: it is missing, for example.
    Io(io::Error),
    /// The file does not start with the marker, so it is not a column file.
    BadMarker,
    /// The file has a format version this code does not know.
    UnknownVersion(u32),
    /// The file is cut short: it ends before the header or the part that
    /// was read does.
    Truncated,
    /// The checksum of this part does not match its bytes: the part is
    /// damaged.
    ChecksumMismatch(ColumnFilePart),
    /// The directory names a column type this code does not know. This is
    /// the byte the file has for it.
    UnknownColumnType(u8),
    /// A text of the column at this position is not UTF-8.
    NotUtf8(usize),
    /// The content of this part does not fit the number of rows of the
    /// file: it has too few or too many bytes for them, or bytes that the
    /// format does not allow.
    WrongContent(ColumnFilePart),
}

impl fmt::Display for ColumnFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ColumnFileError::Io(error) => write!(f, "the column file cannot be read: {error}"),
            ColumnFileError::BadMarker => write!(f, "the file is not a column file"),
            ColumnFileError::UnknownVersion(version) => {
                write!(f, "the column file has the unknown version {version}")
            }
            ColumnFileError::Truncated => write!(f, "the column file is cut short"),
            ColumnFileError::ChecksumMismatch(part) => {
                write!(
                    f,
                    "the checksum of {part} of the column file does not match"
                )
            }
            ColumnFileError::UnknownColumnType(tag) => {
                write!(f, "the column file has the unknown column type {tag}")
            }
            ColumnFileError::NotUtf8(position) => write!(
                f,
                "the column at position {position} of the column file has text that is not UTF-8"
            ),
            ColumnFileError::WrongContent(part) => write!(
                f,
                "the content of {part} of the column file does not fit its number of rows"
            ),
        }
    }
}

impl std::error::Error for ColumnFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ColumnFileError::Io(error) => Some(error),
            _ => None,
        }
    }
}

/// Writes a new column file at `path`, in format version 1, with the rows
/// that have the row numbers `row_numbers` and the columns `columns`. The
/// row at a position has the row number and the value of every column at
/// that position.
///
/// The file is written under its temporary name, the name with
/// [`COLUMN_FILE_TEMPORARY_SUFFIX`] at its end, in the same folder. When it
/// is complete it is closed and renamed to `path`, as
/// [`write_bucket_file`](crate::write_bucket_file) does. So `path` never
/// names a half-written file, and a failure on the way leaves no file at
/// `path`. A file left under the temporary name by an earlier write that
/// did not finish is replaced.
///
/// It fails, and writes nothing, when a column has another number of rows
/// than there are row numbers, and when a text is longer than a `u32`
/// counts. It fails when a file is already at `path`, because a column file
/// is never changed, and when the file cannot be written.
///
/// The file is not forced to disk. The caller does that when it needs it.
pub fn write_column_file(
    path: impl AsRef<Path>,
    row_numbers: &[u64],
    columns: &[Column],
) -> io::Result<()> {
    let path = path.as_ref();
    let bytes = encode(row_numbers, columns)?;
    if path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a file with the name of the column file is already there",
        ));
    }
    let temporary = temporary_path(path);
    // The file is closed when `fs::write` returns, before it is renamed:
    // Windows does not rename a file that is open.
    let written = fs::write(&temporary, bytes).and_then(|()| fs::rename(&temporary, path));
    if written.is_err() {
        // Nothing useful is under the temporary name now. Removing it is
        // only tidying up, so an error of it does not hide the first one.
        let _ = fs::remove_file(&temporary);
    }
    written
}

/// The temporary name of the column file at `path`: the same name with
/// [`COLUMN_FILE_TEMPORARY_SUFFIX`] at its end, in the same folder.
fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(COLUMN_FILE_TEMPORARY_SUFFIX);
    PathBuf::from(name)
}

/// An error for rows and columns that cannot be written as a column file.
fn refused(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// The bytes of the column file of these rows, in version 1.
fn encode(row_numbers: &[u64], columns: &[Column]) -> io::Result<Vec<u8>> {
    let rows = row_numbers.len();
    for (position, column) in columns.iter().enumerate() {
        if column.rows() != rows {
            return Err(refused(format!(
                "the column at position {position} has {} rows, and there are {rows} row numbers",
                column.rows()
            )));
        }
    }
    let column_count = u32::try_from(columns.len())
        .map_err(|_| refused(String::from("a column file cannot hold so many columns")))?;

    // The parts come first, because the directory holds their lengths and
    // checksums.
    let mut parts = Vec::with_capacity(columns.len() + 1);
    let mut row_numbers_part = Vec::with_capacity(rows * 8);
    for row_number in row_numbers {
        row_numbers_part.extend_from_slice(&row_number.to_le_bytes());
    }
    parts.push((ROW_NUMBERS_TAG, row_numbers_part));
    for (position, column) in columns.iter().enumerate() {
        parts.push((column.column_type().tag(), encode_column(column, position)?));
    }

    let header_len = START_LEN + parts.len() * LINE_LEN + CHECKSUM_LEN;
    let parts_len: usize = parts.iter().map(|(_, part)| part.len()).sum();
    let mut bytes = Vec::with_capacity(header_len + parts_len);
    bytes.extend_from_slice(&MARKER);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&(rows as u64).to_le_bytes());
    bytes.extend_from_slice(&column_count.to_le_bytes());
    let mut start = header_len as u64;
    for (tag, part) in &parts {
        let length = part.len() as u64;
        bytes.push(*tag);
        bytes.extend_from_slice(&start.to_le_bytes());
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(&crc32(part).to_le_bytes());
        start += length;
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    debug_assert_eq!(bytes.len(), header_len);
    for (_, part) in &parts {
        bytes.extend_from_slice(part);
    }
    Ok(bytes)
}

/// The bytes of the part of this column, which is at `position`.
fn encode_column(column: &Column, position: usize) -> io::Result<Vec<u8>> {
    let rows = column.rows();
    let present = column.present();
    let mut part = Vec::new();
    match present {
        None => part.push(0),
        Some(bits) => {
            part.push(1);
            part.extend_from_slice(bits);
        }
    }
    // The rows that have a value, in their order.
    let with_value = (0..rows).filter(|&row| column.is_present(row));
    match column.values() {
        Values::Int(numbers) => {
            for row in with_value {
                part.extend_from_slice(&numbers[row].to_le_bytes());
            }
        }
        Values::Float(numbers) => {
            for row in with_value {
                part.extend_from_slice(&numbers[row].to_bits().to_le_bytes());
            }
        }
        Values::Text { texts, starts } => {
            for row in with_value {
                let length = u32::try_from(starts[row + 1] - starts[row]).map_err(|_| {
                    refused(format!(
                        "a text of the column at position {position} is too long for a column file"
                    ))
                })?;
                part.extend_from_slice(&length.to_le_bytes());
            }
            // A row with no value has a text of no bytes in the column, so
            // the run of the column is the run of the file.
            part.extend_from_slice(texts.as_bytes());
        }
    }
    Ok(part)
}

/// One line of the directory: where a part is.
#[derive(Debug, Clone, Copy)]
struct Line {
    /// The number of bytes of the file before the part.
    start: u64,
    /// The length of the part in bytes.
    length: u64,
    /// The CRC-32 of the bytes of the part.
    checksum: u32,
}

/// A column file that is open for reading. [`open_column_file`] gives it.
///
/// The header and the directory are read and checked. The row numbers and
/// each column are read from the file when they are asked for, each by
/// itself.
#[derive(Debug)]
pub struct ColumnFile {
    file: fs::File,
    /// The length of the file in bytes, as it was when the file was opened.
    file_len: u64,
    /// The number of rows.
    rows: u64,
    /// The line of the row numbers.
    row_numbers: Line,
    /// The type and the line of each column.
    columns: Vec<(ColumnType, Line)>,
    /// The bytes read from the file so far.
    bytes_read: u64,
}

/// Opens the column file at `path` for reading.
///
/// Only the header and the directory are read, and their checksum is
/// checked. No row number and no value of a column is read, so a damaged
/// part is not found here: it is found when that part is read.
///
/// It fails with [`ColumnFileError::BadMarker`] for a file that is not a
/// column file, with [`ColumnFileError::UnknownVersion`] for a version this
/// code does not know, with [`ColumnFileError::Truncated`] for a file that
/// ends before its directory does, with
/// [`ColumnFileError::ChecksumMismatch`] of the header when the header or
/// the directory is damaged, and with
/// [`ColumnFileError::UnknownColumnType`] for a column type this code does
/// not know.
pub fn open_column_file(path: impl AsRef<Path>) -> Result<ColumnFile, ColumnFileError> {
    let mut file = fs::File::open(path).map_err(ColumnFileError::Io)?;
    let file_len = file.metadata().map_err(ColumnFileError::Io)?.len();

    let mut header = Vec::with_capacity(START_LEN);
    (&mut file)
        .take(START_LEN as u64)
        .read_to_end(&mut header)
        .map_err(ColumnFileError::Io)?;
    let marker_read = &header[..header.len().min(MARKER.len())];
    if !MARKER.starts_with(marker_read) {
        return Err(ColumnFileError::BadMarker);
    }
    let mut start = Reader(&header);
    start.take(MARKER.len())?;
    let version = start.u32()?;
    if version != VERSION {
        return Err(ColumnFileError::UnknownVersion(version));
    }
    let rows = start.u64()?;
    let column_count = start.u32()?;

    // The directory is read only when the file is long enough to hold it,
    // so a damaged number of columns does not ask for memory the file has
    // no bytes for.
    let rest_len = (u64::from(column_count) + 1) * LINE_LEN as u64 + CHECKSUM_LEN as u64;
    if file_len < START_LEN as u64 + rest_len {
        return Err(ColumnFileError::Truncated);
    }
    let rest_len = usize::try_from(rest_len).map_err(|_| ColumnFileError::Truncated)?;
    header.resize(START_LEN + rest_len, 0);
    read_exactly(&mut file, &mut header[START_LEN..])?;
    let bytes_read = header.len() as u64;

    let (content, checksum) = header.split_at(header.len() - CHECKSUM_LEN);
    if crc32(content) != Reader(checksum).u32()? {
        return Err(ColumnFileError::ChecksumMismatch(ColumnFilePart::Header));
    }

    let mut directory = Reader(&content[START_LEN..]);
    let (tag, row_numbers) = directory.line()?;
    if tag != ROW_NUMBERS_TAG {
        return Err(ColumnFileError::UnknownColumnType(tag));
    }
    let mut columns = Vec::with_capacity(rest_len / LINE_LEN);
    for _ in 0..column_count {
        let (tag, line) = directory.line()?;
        let column_type =
            ColumnType::from_tag(tag).ok_or(ColumnFileError::UnknownColumnType(tag))?;
        columns.push((column_type, line));
    }

    Ok(ColumnFile {
        file,
        file_len,
        rows,
        row_numbers,
        columns,
        bytes_read,
    })
}

/// Fills `bytes` from the file. A file that ends first is cut short.
fn read_exactly(file: &mut fs::File, bytes: &mut [u8]) -> Result<(), ColumnFileError> {
    file.read_exact(bytes).map_err(|error| match error.kind() {
        io::ErrorKind::UnexpectedEof => ColumnFileError::Truncated,
        _ => ColumnFileError::Io(error),
    })
}

impl ColumnFile {
    /// The number of rows of the file.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The number of columns of the file.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// The type of the column at `position`; 0 is the first column.
    ///
    /// # Panics
    ///
    /// When the file has no column at `position`.
    pub fn column_type(&self, position: usize) -> ColumnType {
        self.columns[position].0
    }

    /// The bytes read from the file so far: those of the header and the
    /// directory, and those of every part that was read, each time it was
    /// read.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// Reads the row numbers of the rows, in the order of the rows. Only the
    /// bytes of the row numbers are read from the file, and their checksum
    /// is checked.
    ///
    /// It fails with [`ColumnFileError::Truncated`] when the file ends
    /// before the row numbers do, with [`ColumnFileError::ChecksumMismatch`]
    /// of the row numbers when they are damaged, and with
    /// [`ColumnFileError::WrongContent`] when there are not as many as the
    /// file has rows. The columns are still read after that.
    pub fn read_row_numbers(&mut self) -> Result<Vec<u64>, ColumnFileError> {
        let part = ColumnFilePart::RowNumbers;
        let bytes = self.read_part(self.row_numbers, part)?;
        let wrong = || ColumnFileError::WrongContent(part);
        let rows = usize::try_from(self.rows).map_err(|_| wrong())?;
        if rows.checked_mul(8) != Some(bytes.len()) {
            return Err(wrong());
        }
        let mut rest = Reader(&bytes);
        let mut row_numbers = Vec::with_capacity(rows);
        for _ in 0..rows {
            row_numbers.push(rest.u64()?);
        }
        Ok(row_numbers)
    }

    /// Reads the column at `position`; 0 is the first column. Only the bytes
    /// of that column are read from the file, and their checksum is checked.
    ///
    /// It fails with [`ColumnFileError::Truncated`] when the file ends
    /// before the column does, with [`ColumnFileError::ChecksumMismatch`] of
    /// this column when it is damaged, with [`ColumnFileError::NotUtf8`]
    /// for text that is not UTF-8, and with
    /// [`ColumnFileError::WrongContent`] when the content does not fit the
    /// number of rows. The row numbers and the other columns are still read
    /// after that.
    ///
    /// # Panics
    ///
    /// When the file has no column at `position`.
    pub fn read_column(&mut self, position: usize) -> Result<Column, ColumnFileError> {
        let (column_type, line) = self.columns[position];
        let bytes = self.read_part(line, ColumnFilePart::Column(position))?;
        decode_column(&bytes, column_type, self.rows, position)
    }

    /// Reads the bytes of the part of this line from the file, and checks
    /// their checksum.
    fn read_part(&mut self, line: Line, part: ColumnFilePart) -> Result<Vec<u8>, ColumnFileError> {
        // A part that ends after the file does is not asked for: its length
        // may be any number.
        let end = line.start.checked_add(line.length);
        if end.is_none_or(|end| end > self.file_len) {
            return Err(ColumnFileError::Truncated);
        }
        let length = usize::try_from(line.length).map_err(|_| ColumnFileError::Truncated)?;
        let mut bytes = vec![0; length];
        self.file
            .seek(SeekFrom::Start(line.start))
            .map_err(ColumnFileError::Io)?;
        read_exactly(&mut self.file, &mut bytes)?;
        self.bytes_read += line.length;
        if crc32(&bytes) != line.checksum {
            return Err(ColumnFileError::ChecksumMismatch(part));
        }
        Ok(bytes)
    }
}

/// The column in the bytes of the part of a column of the type
/// `column_type`, in a file of `rows` rows. The column is at `position`.
///
/// Memory is taken a fixed number of times, whatever the number of rows: for
/// the bits of the rows, for the values, and in a text column for the run of
/// the texts and for their starts.
fn decode_column(
    bytes: &[u8],
    column_type: ColumnType,
    rows: u64,
    position: usize,
) -> Result<Column, ColumnFileError> {
    let wrong = || ColumnFileError::WrongContent(ColumnFilePart::Column(position));
    // Inside a part, bytes that end too early do not fit the number of
    // rows: the part itself was read whole.
    let short = |_: ColumnFileError| wrong();
    let rows = usize::try_from(rows).map_err(|_| wrong())?;
    let mut rest = Reader(bytes);

    // The bits of the rows, and the number of rows that have a value.
    let (present, with_value) = match rest.u8().map_err(short)? {
        0 => (None, rows),
        1 => {
            let bits = rest.take(bitmap_len(rows)).map_err(short)?;
            // No bit after the last row is set.
            if !rows.is_multiple_of(8) && bits[bits.len() - 1] >> (rows % 8) != 0 {
                return Err(wrong());
            }
            let with_value: usize = bits.iter().map(|byte| byte.count_ones() as usize).sum();
            (Some(bits), with_value)
        }
        _ => return Err(wrong()),
    };
    let is_present = |row: usize| present.is_none_or(|bits| bits[row / 8] & (1 << (row % 8)) != 0);
    // The length of the values is checked before memory for the rows is
    // taken, so a wrong number of rows does not ask for more memory than
    // the part has bytes for.
    let numbers_len = with_value.checked_mul(8).ok_or_else(wrong)?;

    let values = match column_type {
        ColumnType::Int => {
            if rest.0.len() != numbers_len {
                return Err(wrong());
            }
            let mut numbers = vec![0i64; rows];
            for (row, number) in numbers.iter_mut().enumerate() {
                if is_present(row) {
                    *number = rest.i64().map_err(short)?;
                }
            }
            Values::Int(numbers)
        }
        ColumnType::Float => {
            if rest.0.len() != numbers_len {
                return Err(wrong());
            }
            let mut numbers = vec![0f64; rows];
            for (row, number) in numbers.iter_mut().enumerate() {
                if is_present(row) {
                    *number = f64::from_bits(rest.u64().map_err(short)?);
                }
            }
            Values::Float(numbers)
        }
        ColumnType::Text => {
            let lengths_len = with_value.checked_mul(4).ok_or_else(wrong)?;
            let mut lengths = Reader(rest.take(lengths_len).map_err(short)?);
            // What is left is the run of the texts: one copy of it is the
            // text of every row.
            let run = rest.0;
            let mut starts = Vec::with_capacity(rows + 1);
            let mut start = 0usize;
            for row in 0..rows {
                starts.push(start);
                if is_present(row) {
                    let length = lengths.u32().map_err(short)?;
                    let length = usize::try_from(length).map_err(|_| wrong())?;
                    start = start
                        .checked_add(length)
                        .filter(|&end| end <= run.len())
                        .ok_or_else(wrong)?;
                }
            }
            starts.push(start);
            if start != run.len() {
                return Err(wrong());
            }
            let texts = std::str::from_utf8(run)
                .map_err(|_| ColumnFileError::NotUtf8(position))?
                .to_owned();
            // Every text is UTF-8 by itself: none starts inside a character.
            if !starts.iter().all(|&start| texts.is_char_boundary(start)) {
                return Err(ColumnFileError::NotUtf8(position));
            }
            Values::Text { texts, starts }
        }
    };
    // A column whose rows all have a value keeps no bits, whatever the file
    // says first.
    let present = present
        .filter(|_| with_value < rows)
        .map(|bits| bits.to_vec());
    Ok(Column::from_parts(values, present))
}

/// The bytes not read yet.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// The next `length` bytes, or `Truncated` when fewer are left.
    fn take(&mut self, length: usize) -> Result<&'a [u8], ColumnFileError> {
        if self.0.len() < length {
            return Err(ColumnFileError::Truncated);
        }
        let (taken, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, ColumnFileError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, ColumnFileError> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, ColumnFileError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }

    fn i64(&mut self) -> Result<i64, ColumnFileError> {
        let bytes = self.take(8)?;
        Ok(i64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }

    /// The next line of the directory, with its type.
    fn line(&mut self) -> Result<(u8, Line), ColumnFileError> {
        let tag = self.u8()?;
        let line = Line {
            start: self.u64()?,
            length: self.u64()?,
            checksum: self.u32()?,
        };
        Ok((tag, line))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column::ColumnValue;

    /// A temporary folder and the path of a column file in it.
    fn folder_and_path() -> (tempfile::TempDir, PathBuf) {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("columns-000001");
        (folder, path)
    }

    /// Writes a file with these rows and opens it.
    fn written(row_numbers: &[u64], columns: &[Column]) -> (tempfile::TempDir, PathBuf) {
        let (folder, path) = folder_and_path();
        write_column_file(&path, row_numbers, columns).expect("the file is written");
        (folder, path)
    }

    /// Whether two columns have the same type, rows and values. Two floats
    /// are the same when their bits are.
    fn assert_same(read: &Column, written: &Column) {
        assert_eq!(read.column_type(), written.column_type());
        assert_eq!(read.rows(), written.rows());
        assert_eq!(read.has_missing(), written.has_missing());
        for row in 0..written.rows() {
            match (read.value(row), written.value(row)) {
                (Some(ColumnValue::Float(read)), Some(ColumnValue::Float(written))) => {
                    assert_eq!(read.to_bits(), written.to_bits(), "row {row}")
                }
                (read, written) => assert_eq!(read, written, "row {row}"),
            }
        }
    }

    /// Writes the rows, reads the row numbers and every column back and
    /// compares them.
    fn round_trip(row_numbers: &[u64], columns: &[Column]) {
        let (_folder, path) = written(row_numbers, columns);
        let mut file = open_column_file(&path).expect("the file is opened");
        assert_eq!(file.rows(), row_numbers.len() as u64);
        assert_eq!(file.column_count(), columns.len());
        assert_eq!(file.read_row_numbers().expect("row numbers"), row_numbers);
        for (position, column) in columns.iter().enumerate() {
            assert_eq!(file.column_type(position), column.column_type());
            let read = file.read_column(position).expect("the column is read");
            assert_same(&read, column);
        }
    }

    /// Three columns, one of each type, of five rows, with missing values in
    /// the second and the third.
    fn three_columns() -> (Vec<u64>, Vec<Column>) {
        let row_numbers = vec![11, 12, 13, 14, 15];
        let columns = vec![
            Column::from_ints([Some(-2), Some(-1), Some(0), Some(1), Some(2)]),
            Column::from_floats([Some(0.5), None, Some(-7.25), Some(1e300), None]),
            Column::from_texts([Some("one"), Some(""), None, Some("vier"), Some("fünf")]),
        ];
        (row_numbers, columns)
    }

    /// The u64 at `at` in `bytes`.
    fn u64_at(bytes: &[u8], at: usize) -> u64 {
        u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
    }

    /// Where the part with this line of the directory starts, and its
    /// length: line 0 is that of the row numbers, line 1 that of the first
    /// column.
    fn part_of(bytes: &[u8], line: usize) -> (usize, usize) {
        let at = START_LEN + line * LINE_LEN;
        (
            u64_at(bytes, at + 1) as usize,
            u64_at(bytes, at + 9) as usize,
        )
    }

    /// Writes new checksums for the header and for the part of this line,
    /// after a test changed bytes of them.
    fn fix_checksums(bytes: &mut [u8], line: usize) {
        let (start, length) = part_of(bytes, line);
        let checksum = crc32(&bytes[start..start + length]);
        let at = START_LEN + line * LINE_LEN + 17;
        bytes[at..at + 4].copy_from_slice(&checksum.to_le_bytes());
        fix_header_checksum(bytes);
    }

    /// Writes a new checksum for the header, after a test changed it.
    fn fix_header_checksum(bytes: &mut [u8]) {
        let column_count = u32::from_le_bytes(bytes[20..24].try_into().expect("four bytes"));
        let end = START_LEN + (column_count as usize + 1) * LINE_LEN;
        let checksum = crc32(&bytes[..end]);
        bytes[end..end + 4].copy_from_slice(&checksum.to_le_bytes());
    }

    #[test]
    fn a_file_of_each_column_type_is_written_and_read_back() {
        let row_numbers = [5, 3, 900];
        round_trip(
            &row_numbers,
            &[Column::from_ints([Some(1), Some(-1), Some(i64::MIN)])],
        );
        round_trip(
            &row_numbers,
            &[Column::from_floats([Some(1.5), Some(-2.5), Some(1e-300)])],
        );
        round_trip(
            &row_numbers,
            &[Column::from_texts([Some("a"), Some("bc"), Some("def")])],
        );
    }

    #[test]
    fn a_file_of_all_three_types_is_written_and_read_back() {
        let (row_numbers, columns) = three_columns();
        round_trip(&row_numbers, &columns);
    }

    #[test]
    fn a_column_with_missing_values_and_one_without_are_read_back() {
        let row_numbers: Vec<u64> = (0..19).collect();
        let with = |row: &u64| (row % 3 != 1).then_some(*row as i64);
        let columns = [
            Column::from_ints(row_numbers.iter().map(with)),
            Column::from_ints(row_numbers.iter().map(|row| Some(*row as i64))),
            Column::from_floats(row_numbers.iter().map(|row| with(row).map(|n| n as f64))),
            Column::from_texts(
                row_numbers
                    .iter()
                    .map(|row| with(row).map(|n| n.to_string())),
            ),
            // Every row is missing.
            Column::from_texts(row_numbers.iter().map(|_| None::<&str>)),
            Column::from_ints(row_numbers.iter().map(|_| None)),
        ];
        assert!(columns[0].has_missing());
        assert!(!columns[1].has_missing());
        round_trip(&row_numbers, &columns);

        // The column without missing values has no bits in the file: one
        // byte, and 8 bytes for each row. The one with them has 3 bytes of
        // bits, and no bytes for the 6 rows with no value.
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        let (start, length) = part_of(&bytes, 2);
        assert_eq!(bytes[start], 0);
        assert_eq!(length, 1 + 19 * 8);
        let (start, length) = part_of(&bytes, 1);
        assert_eq!(bytes[start], 1);
        assert_eq!(length, 1 + 3 + 13 * 8);
    }

    #[test]
    fn a_file_of_no_rows_is_written_and_read_back() {
        round_trip(
            &[],
            &[
                Column::from_ints(Vec::<Option<i64>>::new()),
                Column::from_floats(Vec::<Option<f64>>::new()),
                Column::from_texts(Vec::<Option<&str>>::new()),
            ],
        );
        // And one with no columns either.
        round_trip(&[], &[]);
    }

    #[test]
    fn a_file_of_one_row_is_written_and_read_back() {
        round_trip(
            &[u64::MAX],
            &[
                Column::from_ints([Some(i64::MAX)]),
                Column::from_floats([Some(-1.0)]),
                Column::from_texts([Some("the only row")]),
                Column::from_ints([None]),
                Column::from_texts([None::<&str>]),
            ],
        );
    }

    #[test]
    fn an_empty_text_and_text_with_characters_of_several_bytes_are_read_back() {
        let texts = ["", "ä", "日本語", "", "🙂 and more", "naïve", ""];
        let column = Column::from_texts(texts.map(Some));
        let row_numbers: Vec<u64> = (1..=texts.len() as u64).collect();
        round_trip(&row_numbers, std::slice::from_ref(&column));

        let (_folder, path) = written(&row_numbers, &[column]);
        let mut file = open_column_file(&path).expect("the file is opened");
        let read = file.read_column(0).expect("the column is read");
        for (row, text) in texts.iter().enumerate() {
            assert_eq!(read.value(row), Some(ColumnValue::Text(text)), "row {row}");
        }
    }

    #[test]
    fn a_text_column_that_is_read_is_one_run_of_bytes() {
        let column = Column::from_texts([Some("ab"), None, Some(""), Some("cde")]);
        let (_folder, path) = written(&[1, 2, 3, 4], &[column]);
        let mut file = open_column_file(&path).expect("the file is opened");
        let read = file.read_column(0).expect("the column is read");
        let Values::Text { texts, starts } = read.values() else {
            panic!("a text column");
        };
        assert_eq!(texts, "abcde");
        assert_eq!(starts, &[0, 2, 2, 2, 5]);
    }

    #[test]
    fn the_bits_of_both_infinities_and_both_zeros_come_back_as_they_were() {
        let values = [
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.0,
            -0.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::NAN,
        ];
        let row_numbers: Vec<u64> = (0..values.len() as u64).collect();
        let (_folder, path) = written(&row_numbers, &[Column::from_floats(values.map(Some))]);
        let mut file = open_column_file(&path).expect("the file is opened");
        let read = file.read_column(0).expect("the column is read");
        for (row, value) in values.iter().enumerate() {
            let Some(ColumnValue::Float(read)) = read.value(row) else {
                panic!("row {row} has a float");
            };
            assert_eq!(read.to_bits(), value.to_bits(), "row {row}");
        }
        assert_ne!(0.0f64.to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn the_bytes_of_a_small_file_are_the_ones_the_format_describes() {
        let (_folder, path) = written(
            &[7, 9],
            &[
                Column::from_ints([Some(-1), None]),
                Column::from_texts([Some("é"), Some("xy")]),
            ],
        );
        let bytes = fs::read(&path).expect("the file is there");

        let row_numbers_part = [7u64.to_le_bytes(), 9u64.to_le_bytes()].concat();
        let int_part = [&[1u8, 0b01][..], &(-1i64).to_le_bytes()].concat();
        let text_part = [
            &[0u8][..],
            &2u32.to_le_bytes(),
            &2u32.to_le_bytes(),
            "éxy".as_bytes(),
        ]
        .concat();

        let mut expected = Vec::new();
        expected.extend_from_slice(b"PLICOLMN");
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(&2u64.to_le_bytes());
        expected.extend_from_slice(&2u32.to_le_bytes());
        let mut start = (24 + 3 * 21 + 4) as u64;
        for (tag, part) in [(0, &row_numbers_part), (1, &int_part), (3, &text_part)] {
            expected.push(tag);
            expected.extend_from_slice(&start.to_le_bytes());
            expected.extend_from_slice(&(part.len() as u64).to_le_bytes());
            expected.extend_from_slice(&crc32(part).to_le_bytes());
            start += part.len() as u64;
        }
        let checksum = crc32(&expected);
        expected.extend_from_slice(&checksum.to_le_bytes());
        expected.extend_from_slice(&row_numbers_part);
        expected.extend_from_slice(&int_part);
        expected.extend_from_slice(&text_part);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn the_file_is_written_under_the_temporary_name_and_renamed() {
        let (row_numbers, columns) = three_columns();
        let (folder, path) = folder_and_path();
        let temporary = temporary_path(&path);
        assert_eq!(
            temporary,
            folder.path().join("columns-000001.tmp"),
            "the temporary name"
        );
        // What an earlier write left under the temporary name is replaced.
        fs::write(&temporary, b"left over").expect("a leftover file");
        write_column_file(&path, &row_numbers, &columns).expect("the file is written");
        assert!(path.exists());
        assert!(!temporary.exists());

        // A folder in the way of the temporary name: the write fails, and
        // nothing is at the real name.
        let second = folder.path().join("columns-000002");
        fs::create_dir(temporary_path(&second)).expect("a folder");
        assert!(write_column_file(&second, &row_numbers, &columns).is_err());
        assert!(!second.exists());
    }

    #[test]
    fn a_file_that_is_there_is_not_written_over() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let before = fs::read(&path).expect("the file is there");
        let error = write_column_file(&path, &[1], &[]).expect_err("the file is there");
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).expect("the file is there"), before);
    }

    #[test]
    fn columns_with_another_number_of_rows_are_refused_and_nothing_is_written() {
        let (folder, path) = folder_and_path();
        for columns in [
            vec![Column::from_ints([Some(1), Some(2)])],
            vec![
                Column::from_ints([Some(1), Some(2), Some(3)]),
                Column::from_texts([Some("a"), Some("b"), Some("c"), Some("d")]),
            ],
            vec![Column::from_floats(Vec::<Option<f64>>::new())],
        ] {
            let error = write_column_file(&path, &[1, 2, 3], &columns).expect_err("refused");
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(!error.to_string().contains('\n'));
            let left: Vec<_> = fs::read_dir(folder.path()).expect("the folder").collect();
            assert!(left.is_empty(), "nothing is written");
        }
    }

    #[test]
    fn opening_reads_the_header_and_the_directory_only() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let file = open_column_file(&path).expect("the file is opened");
        let header_len = (START_LEN + 4 * LINE_LEN + CHECKSUM_LEN) as u64;
        assert_eq!(file.bytes_read(), header_len);

        // The parts are not looked at: a file with every part damaged is
        // still opened.
        let mut bytes = fs::read(&path).expect("the file is there");
        for byte in &mut bytes[header_len as usize..] {
            *byte ^= 0xFF;
        }
        fs::write(&path, &bytes).expect("the file is changed");
        let file = open_column_file(&path).expect("the file is opened");
        assert_eq!(file.rows(), 5);
        assert_eq!(file.column_count(), 3);
        assert_eq!(file.column_type(0), ColumnType::Int);
        assert_eq!(file.column_type(1), ColumnType::Float);
        assert_eq!(file.column_type(2), ColumnType::Text);
    }

    #[test]
    fn reading_one_column_of_several_reads_fewer_bytes_than_the_file_has() {
        let row_numbers: Vec<u64> = (0..500).collect();
        let columns: Vec<Column> = (0..6)
            .map(|column| {
                Column::from_ints(row_numbers.iter().map(|row| Some((row * column) as i64)))
            })
            .collect();
        let (_folder, path) = written(&row_numbers, &columns);
        let file_len = fs::metadata(&path).expect("the file is there").len();

        let mut file = open_column_file(&path).expect("the file is opened");
        let header_len = file.bytes_read();
        let read = file.read_column(4).expect("the column is read");
        assert_same(&read, &columns[4]);
        // The header, the directory and the one column: one byte and 8
        // bytes for each row.
        assert_eq!(file.bytes_read(), header_len + 1 + 500 * 8);
        assert!(file.bytes_read() < file_len / 4);

        // The row numbers add their own bytes, and a second read of a
        // column is counted again.
        file.read_row_numbers().expect("the row numbers are read");
        assert_eq!(file.bytes_read(), header_len + 1 + 500 * 8 + 500 * 8);
        file.read_column(4).expect("the column is read");
        assert_eq!(file.bytes_read(), header_len + 2 * (1 + 500 * 8) + 500 * 8);
        assert!(file.bytes_read() < file_len);
    }

    #[test]
    fn a_file_that_is_missing_is_a_failed_read() {
        let (_folder, path) = folder_and_path();
        let error = open_column_file(&path).expect_err("no file");
        assert!(matches!(error, ColumnFileError::Io(_)), "{error:?}");
    }

    #[test]
    fn a_file_with_another_marker_is_not_a_column_file() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let mut bytes = fs::read(&path).expect("the file is there");
        bytes[..8].copy_from_slice(b"PLIBUCKT");
        fs::write(&path, &bytes).expect("the file is changed");
        let error = open_column_file(&path).expect_err("another marker");
        assert!(matches!(error, ColumnFileError::BadMarker), "{error:?}");

        // A short file that does not start as the marker does.
        fs::write(&path, b"PLX").expect("the file is changed");
        let error = open_column_file(&path).expect_err("another marker");
        assert!(matches!(error, ColumnFileError::BadMarker), "{error:?}");
    }

    #[test]
    fn a_file_of_another_version_is_refused_with_its_version() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let mut bytes = fs::read(&path).expect("the file is there");
        for version in [0u32, 2, 77] {
            bytes[8..12].copy_from_slice(&version.to_le_bytes());
            fix_header_checksum(&mut bytes);
            fs::write(&path, &bytes).expect("the file is changed");
            let error = open_column_file(&path).expect_err("another version");
            assert!(
                matches!(error, ColumnFileError::UnknownVersion(found) if found == version),
                "{error:?}"
            );
        }
    }

    #[test]
    fn a_file_cut_inside_the_header_or_the_directory_is_cut_short() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        let header_len = START_LEN + 4 * LINE_LEN + CHECKSUM_LEN;
        for length in [0, 1, 7, 8, 11, 12, 23, 24, 25, 60, header_len - 1] {
            fs::write(&path, &bytes[..length]).expect("the file is cut");
            let error = open_column_file(&path).expect_err("a cut file");
            assert!(
                matches!(error, ColumnFileError::Truncated),
                "{length}: {error:?}"
            );
        }
    }

    #[test]
    fn a_file_cut_inside_a_part_gives_the_parts_before_the_cut() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        // The starts of the four parts, and the end of the file.
        let mut edges: Vec<usize> = (0..4).map(|line| part_of(&bytes, line).0).collect();
        edges.push(bytes.len());

        // Every length from the end of the header to one byte before the
        // end of the file.
        for length in edges[0]..bytes.len() {
            fs::write(&path, &bytes[..length]).expect("the file is cut");
            let mut file = open_column_file(&path).expect("the header is whole");
            // The part `line` ends at `edges[line + 1]`.
            let whole = |line: usize| edges[line + 1] <= length;
            let row_numbers_read = file.read_row_numbers();
            if whole(0) {
                assert_eq!(row_numbers_read.expect("the row numbers"), row_numbers);
            } else {
                let error = row_numbers_read.expect_err("cut");
                assert!(
                    matches!(error, ColumnFileError::Truncated),
                    "{length}: {error:?}"
                );
            }
            for (position, column) in columns.iter().enumerate() {
                let read = file.read_column(position);
                if whole(position + 1) {
                    assert_same(&read.expect("the column is read"), column);
                } else {
                    let error = read.expect_err("cut");
                    assert!(
                        matches!(error, ColumnFileError::Truncated),
                        "{length}, column {position}: {error:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn one_byte_changed_in_the_header_is_reported_for_the_header() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        let header_len = START_LEN + 4 * LINE_LEN + CHECKSUM_LEN;
        // Every byte after the marker and the version: the numbers of rows
        // and columns, the directory, and the checksum itself.
        for at in 12..header_len {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x01;
            fs::write(&path, &damaged).expect("the file is changed");
            let error = open_column_file(&path).expect_err("a damaged header");
            // A changed number of columns can ask for a directory that is
            // longer than the file.
            let cut = (20..24).contains(&at) && matches!(error, ColumnFileError::Truncated);
            assert!(
                cut || matches!(
                    error,
                    ColumnFileError::ChecksumMismatch(ColumnFilePart::Header)
                ),
                "byte {at}: {error:?}"
            );
        }
        // The lowest byte of the number of rows.
        let mut damaged = bytes.clone();
        damaged[12] ^= 0x40;
        fs::write(&path, &damaged).expect("the file is changed");
        let error = open_column_file(&path).expect_err("a damaged header");
        assert!(
            matches!(
                error,
                ColumnFileError::ChecksumMismatch(ColumnFilePart::Header)
            ),
            "{error:?}"
        );
    }

    #[test]
    fn one_byte_changed_in_the_row_numbers_is_reported_for_them_only() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let mut bytes = fs::read(&path).expect("the file is there");
        let (start, length) = part_of(&bytes, 0);
        bytes[start + length / 2] ^= 0x10;
        fs::write(&path, &bytes).expect("the file is changed");

        let mut file = open_column_file(&path).expect("the header is whole");
        let error = file.read_row_numbers().expect_err("damaged row numbers");
        assert!(
            matches!(
                error,
                ColumnFileError::ChecksumMismatch(ColumnFilePart::RowNumbers)
            ),
            "{error:?}"
        );
        // The damaged part does not stop the reading of the others.
        for (position, column) in columns.iter().enumerate() {
            assert_same(&file.read_column(position).expect("read"), column);
        }
    }

    #[test]
    fn one_byte_changed_in_one_column_is_reported_for_that_column_only() {
        let (row_numbers, columns) = three_columns();
        for damaged in 0..columns.len() {
            let (_folder, path) = written(&row_numbers, &columns);
            let mut bytes = fs::read(&path).expect("the file is there");
            let (start, length) = part_of(&bytes, damaged + 1);
            bytes[start + length - 1] ^= 0x80;
            fs::write(&path, &bytes).expect("the file is changed");

            let mut file = open_column_file(&path).expect("the header is whole");
            // The damaged column is asked for first: the others are read
            // after its error.
            let error = file.read_column(damaged).expect_err("a damaged column");
            assert!(
                matches!(
                    error,
                    ColumnFileError::ChecksumMismatch(ColumnFilePart::Column(position))
                        if position == damaged
                ),
                "column {damaged}: {error:?}"
            );
            assert_eq!(file.read_row_numbers().expect("row numbers"), row_numbers);
            for (position, column) in columns.iter().enumerate() {
                if position != damaged {
                    assert_same(&file.read_column(position).expect("read"), column);
                }
            }
        }
    }

    #[test]
    fn a_column_type_that_is_not_known_is_refused_with_its_number() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        // The type of the second column, and the type in the line of the
        // row numbers, which is 0.
        for (line, tag) in [(2, 4u8), (2, 0), (2, 255), (0, 1)] {
            let mut changed = bytes.clone();
            changed[START_LEN + line * LINE_LEN] = tag;
            fix_header_checksum(&mut changed);
            fs::write(&path, &changed).expect("the file is changed");
            let error = open_column_file(&path).expect_err("an unknown type");
            assert!(
                matches!(error, ColumnFileError::UnknownColumnType(found) if found == tag),
                "{error:?}"
            );
        }
    }

    #[test]
    fn text_that_is_not_utf_8_is_refused_and_the_other_columns_are_read() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let bytes = fs::read(&path).expect("the file is there");
        let (start, length) = part_of(&bytes, 3);

        // The last byte of the texts, the "f" of "fünf", becomes a byte
        // that no UTF-8 text has.
        let mut changed = bytes.clone();
        changed[start + length - 1] = 0xFF;
        fix_checksums(&mut changed, 3);
        fs::write(&path, &changed).expect("the file is changed");
        let mut file = open_column_file(&path).expect("the header is whole");
        let error = file.read_column(2).expect_err("not UTF-8");
        assert!(matches!(error, ColumnFileError::NotUtf8(2)), "{error:?}");
        assert_same(&file.read_column(0).expect("read"), &columns[0]);
        assert_same(&file.read_column(1).expect("read"), &columns[1]);

        // The run of the texts is UTF-8, and one text ends inside a
        // character: "vier" gets the first byte of the "ü" of "fünf", so
        // the lengths 4 and 5 become 6 and 3.
        let mut changed = bytes.clone();
        let lengths = start + 1 + 1;
        assert_eq!(changed[lengths + 8..lengths + 12], 4u32.to_le_bytes());
        assert_eq!(changed[lengths + 12..lengths + 16], 5u32.to_le_bytes());
        changed[lengths + 8] = 6;
        changed[lengths + 12] = 3;
        fix_checksums(&mut changed, 3);
        fs::write(&path, &changed).expect("the file is changed");
        let mut file = open_column_file(&path).expect("the header is whole");
        let error = file.read_column(2).expect_err("not UTF-8");
        assert!(matches!(error, ColumnFileError::NotUtf8(2)), "{error:?}");
    }

    /// Writes a file of one column and 3 rows whose column part is `part`,
    /// with checksums that match, and reads the column.
    fn read_column_part(column_type: ColumnType, part: &[u8]) -> Result<Column, ColumnFileError> {
        let (_folder, path) = folder_and_path();
        let row_numbers_part: Vec<u8> = [1u64, 2, 3].iter().flat_map(|n| n.to_le_bytes()).collect();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MARKER);
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&3u64.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        let mut start = (START_LEN + 2 * LINE_LEN + CHECKSUM_LEN) as u64;
        for (tag, part) in [
            (ROW_NUMBERS_TAG, &row_numbers_part[..]),
            (column_type.tag(), part),
        ] {
            bytes.push(tag);
            bytes.extend_from_slice(&start.to_le_bytes());
            bytes.extend_from_slice(&(part.len() as u64).to_le_bytes());
            bytes.extend_from_slice(&crc32(part).to_le_bytes());
            start += part.len() as u64;
        }
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes.extend_from_slice(&row_numbers_part);
        bytes.extend_from_slice(part);
        fs::write(&path, &bytes).expect("the file is written");

        let mut file = open_column_file(&path).expect("the header is whole");
        assert_eq!(file.read_row_numbers().expect("row numbers"), [1, 2, 3]);
        file.read_column(0)
    }

    #[test]
    fn a_part_whose_content_does_not_fit_the_number_of_rows_is_refused() {
        let ints =
            |count: usize| -> Vec<u8> { (0..count).flat_map(|_| 7i64.to_le_bytes()).collect() };
        let with = |start: &[u8], rest: Vec<u8>| [start, &rest[..]].concat();
        let lengths = |lengths: &[u32]| -> Vec<u8> {
            lengths
                .iter()
                .flat_map(|length| length.to_le_bytes())
                .collect()
        };

        // The parts of 3 rows that are right are read.
        for (column_type, part) in [
            (ColumnType::Int, with(&[0], ints(3))),
            (ColumnType::Float, with(&[1, 0b101], ints(2))),
            (
                ColumnType::Text,
                with(&[0], with(&lengths(&[1, 0, 2]), b"abc".to_vec())),
            ),
            // The file says that values are missing, and none is.
            (ColumnType::Int, with(&[1, 0b111], ints(3))),
        ] {
            let column = read_column_part(column_type, &part).expect("the part is right");
            assert_eq!(column.rows(), 3);
        }
        let all = read_column_part(ColumnType::Int, &with(&[1, 0b111], ints(3))).expect("right");
        assert!(!all.has_missing());

        for (what, column_type, part) in [
            ("no bytes", ColumnType::Int, vec![]),
            ("too few values", ColumnType::Int, with(&[0], ints(2))),
            ("too many values", ColumnType::Int, with(&[0], ints(4))),
            ("half a value", ColumnType::Float, with(&[0], vec![0; 20])),
            ("a first byte of 2", ColumnType::Int, with(&[2], ints(3))),
            ("no bits", ColumnType::Float, vec![1]),
            (
                "more values than bits",
                ColumnType::Int,
                with(&[1, 0b001], ints(2)),
            ),
            (
                "fewer values than bits",
                ColumnType::Float,
                with(&[1, 0b011], ints(1)),
            ),
            (
                "a bit after the last row",
                ColumnType::Int,
                with(&[1, 0b1011], ints(3)),
            ),
            (
                "too few lengths",
                ColumnType::Text,
                with(&[0], lengths(&[0, 0])),
            ),
            (
                "fewer bytes than the lengths say",
                ColumnType::Text,
                with(&[0], with(&lengths(&[1, 1, 2]), b"abc".to_vec())),
            ),
            (
                "more bytes than the lengths say",
                ColumnType::Text,
                with(&[0], with(&lengths(&[1, 0, 1]), b"abc".to_vec())),
            ),
            (
                "a length past every byte",
                ColumnType::Text,
                with(
                    &[0],
                    with(&lengths(&[u32::MAX, u32::MAX, 3]), b"abc".to_vec()),
                ),
            ),
        ] {
            let error = read_column_part(column_type, &part).expect_err(what);
            assert!(
                matches!(
                    error,
                    ColumnFileError::WrongContent(ColumnFilePart::Column(0))
                ),
                "{what}: {error:?}"
            );
        }
    }

    #[test]
    fn row_numbers_that_do_not_fit_the_number_of_rows_are_refused() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let mut bytes = fs::read(&path).expect("the file is there");
        // The file says 4 rows, and has the row numbers of 5.
        bytes[12..20].copy_from_slice(&4u64.to_le_bytes());
        fix_header_checksum(&mut bytes);
        fs::write(&path, &bytes).expect("the file is changed");
        let mut file = open_column_file(&path).expect("the header is whole");
        let error = file.read_row_numbers().expect_err("too many row numbers");
        assert!(
            matches!(
                error,
                ColumnFileError::WrongContent(ColumnFilePart::RowNumbers)
            ),
            "{error:?}"
        );
        let error = file.read_column(0).expect_err("too many values");
        assert!(
            matches!(
                error,
                ColumnFileError::WrongContent(ColumnFilePart::Column(0))
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_part_that_the_directory_places_after_the_end_of_the_file_is_cut_short() {
        let (row_numbers, columns) = three_columns();
        let (_folder, path) = written(&row_numbers, &columns);
        let mut bytes = fs::read(&path).expect("the file is there");
        // The length of the first column becomes the highest number.
        let at = START_LEN + LINE_LEN + 9;
        bytes[at..at + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        fix_header_checksum(&mut bytes);
        fs::write(&path, &bytes).expect("the file is changed");
        let mut file = open_column_file(&path).expect("the header is whole");
        let error = file.read_column(0).expect_err("no such bytes");
        assert!(matches!(error, ColumnFileError::Truncated), "{error:?}");
        assert_same(&file.read_column(1).expect("read"), &columns[1]);
    }

    #[test]
    fn every_error_has_a_message_of_one_line() {
        let errors = [
            ColumnFileError::Io(io::Error::new(io::ErrorKind::NotFound, "no such file")),
            ColumnFileError::BadMarker,
            ColumnFileError::UnknownVersion(9),
            ColumnFileError::Truncated,
            ColumnFileError::ChecksumMismatch(ColumnFilePart::Header),
            ColumnFileError::ChecksumMismatch(ColumnFilePart::RowNumbers),
            ColumnFileError::ChecksumMismatch(ColumnFilePart::Column(4)),
            ColumnFileError::UnknownColumnType(9),
            ColumnFileError::NotUtf8(2),
            ColumnFileError::WrongContent(ColumnFilePart::Column(7)),
        ];
        for error in &errors {
            let message = error.to_string();
            assert!(!message.is_empty());
            assert!(!message.contains('\n'), "{message}");
        }
        assert_eq!(
            errors[4].to_string(),
            "the checksum of the header of the column file does not match"
        );
        assert_eq!(
            errors[5].to_string(),
            "the checksum of the row numbers of the column file does not match"
        );
        assert_eq!(
            errors[6].to_string(),
            "the checksum of the column at position 4 of the column file does not match"
        );
        assert_eq!(
            errors[8].to_string(),
            "the column at position 2 of the column file has text that is not UTF-8"
        );
    }
}
