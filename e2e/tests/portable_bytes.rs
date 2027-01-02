//! No code that writes or reads a store file uses the byte order or the
//! number sizes of the machine it runs on. A file written on one machine
//! is then the same bytes on every other.
//!
//! This is a check of the source text of the three crates that write and
//! read the files of a store or of a table, `pli-engine`, `pli-local` and
//! `pli-columnar`: every file under their `src/` folders, the unit tests in them included. A number goes into a
//! file through `to_le_bytes` and comes out through `from_le_bytes`, on a
//! `u32`, a `u64` or an `i64`. A floating-point number goes through
//! `to_bits` and `from_bits`, as a `u64`. What is refused:
//!
//! - the byte order of the machine: `to_ne_bytes`, `from_ne_bytes`;
//! - a `usize` or an `isize` written or read as it is, since its size is
//!   that of the machine: `usize::from_le_bytes`, a length such as
//!   `value.len().to_le_bytes()`, a number cast with `as usize` and
//!   written; a length is cast to a `u64` or a `u32` first;
//! - a number read that is not a `u32`, a `u64` or an `i64`, an `f64`
//!   among them, and big-endian byte order, which no format of a store
//!   uses;
//! - the bytes of a value in memory, used as they are: `transmute`,
//!   `align_to`, `from_raw_parts`, and the size of a `usize`.
//!
//! The check reads text, so it does not follow the type of every variable.
//! The kept stores of `kept_store.rs` are the other half: their bytes are
//! fixed, and every build on every system must read them.

use std::fs;
use std::path::{Path, PathBuf};

/// Text that no file-format code may hold, and what is wrong with it.
const REFUSED: [(&str, &str); 14] = [
    ("_ne_bytes", "the byte order of the machine"),
    ("usize::from_", "a usize read as it is"),
    ("isize::from_", "an isize read as it is"),
    ("usize::to_", "a usize written as it is"),
    ("isize::to_", "an isize written as it is"),
    ("len().to_", "a length, a usize, written as it is"),
    ("usize).to_", "a usize written as it is"),
    ("isize).to_", "an isize written as it is"),
    ("usize.to_", "a usize written as it is"),
    ("isize.to_", "an isize written as it is"),
    ("size_of::<usize>", "the size of a usize"),
    ("transmute", "the bytes of a value in memory"),
    ("align_to", "the bytes of a value in memory"),
    ("from_raw_parts", "the bytes of a value in memory"),
];

/// What is wrong in `source`: one line of text for each finding.
fn problems_in(source: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for (number, line) in source.lines().enumerate() {
        // Spaces are left out, so `x as usize) . to_le_bytes()` is found.
        let dense: String = line.chars().filter(|c| !c.is_whitespace()).collect();
        for (text, why) in REFUSED {
            if dense.contains(text) {
                problems.push(format!("line {}: {why}: {}", number + 1, line.trim()));
            }
        }
        // Every number that is read names its type, and that type has a
        // fixed size.
        for (at, _) in dense.match_indices("::from_le_bytes") {
            let before = &dense[..at];
            if !(before.ends_with("u32") || before.ends_with("u64") || before.ends_with("i64")) {
                problems.push(format!(
                    "line {}: a number read that is not a u32, a u64 or an i64: {}",
                    number + 1,
                    line.trim()
                ));
            }
        }
        if dense.contains("_be_bytes") {
            problems.push(format!(
                "line {}: big-endian byte order, and the formats are little-endian: {}",
                number + 1,
                line.trim()
            ));
        }
    }
    problems
}

/// Every `.rs` file under `folder`, the folders inside it included.
fn rust_files(folder: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(folder).expect("the folder is read") {
        let path = entry.expect("an entry of the folder").path();
        if path.is_dir() {
            rust_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

#[test]
fn the_check_finds_what_it_refuses() {
    for bad in [
        "bytes.extend_from_slice(&count.to_ne_bytes());",
        "let count = u64::from_ne_bytes(eight);",
        "let count = usize::from_le_bytes(eight);",
        "bytes.extend_from_slice(&usize::to_le_bytes(count));",
        "bytes.extend_from_slice(&value.len().to_le_bytes());",
        "bytes.extend_from_slice(&(count as usize).to_le_bytes());",
        "bytes.extend_from_slice(&(count as usize) . to_le_bytes());",
        "bytes.extend_from_slice(&7usize.to_le_bytes());",
        "bytes.extend_from_slice(&7_isize.to_le_bytes());",
        "let width = std::mem::size_of::<usize>();",
        "let bytes: [u8; 8] = unsafe { std::mem::transmute(count) };",
        "let (_, numbers, _) = unsafe { bytes.align_to::<u64>() };",
        "let bytes = unsafe { std::slice::from_raw_parts(pointer, 8) };",
        "let count = u16::from_le_bytes(two);",
        "let count = i32::from_le_bytes(four);",
        "let number = f64::from_le_bytes(eight);",
        "let number = i64::from_ne_bytes(eight);",
        "let number = i64::from_be_bytes(eight);",
        "let count = <[u8; 8]>::from_le_bytes(eight);",
        "bytes.extend_from_slice(&count.to_be_bytes());",
        "let count = u64::from_be_bytes(eight);",
    ] {
        assert!(!problems_in(bad).is_empty(), "{bad}");
    }
    for good in [
        "bytes.extend_from_slice(&VERSION.to_le_bytes());",
        "bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());",
        "Ok(u32::from_le_bytes(bytes.try_into().expect(\"four bytes\")))",
        "u64::from_le_bytes(bytes[at..at + 8].try_into().expect(\"eight bytes\"))",
        "let capacity = usize::try_from(count).map_err(|_| BucketFileError::Truncated)?;",
        "const HEADER_LEN: usize = MARKER.len() + 4 + 8;",
        "bytes.extend_from_slice(&(-7i64).to_le_bytes());",
        "let number = i64::from_le_bytes(eight);",
        "i64::from_le_bytes(bytes[at..at + 8].try_into().expect(\"eight bytes\"))",
        "bytes.extend_from_slice(&number.to_bits().to_le_bytes());",
        "let number = f64::from_bits(u64::from_le_bytes(eight));",
    ] {
        assert_eq!(problems_in(good), Vec::<String>::new(), "{good}");
    }
}

#[test]
fn no_file_format_code_uses_the_byte_order_or_the_number_sizes_of_the_machine() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    rust_files(&workspace.join("engine").join("src"), &mut files);
    rust_files(&workspace.join("local").join("src"), &mut files);
    rust_files(&workspace.join("columnar").join("src"), &mut files);
    files.sort();

    // The seven modules that hold a file format are among them, and they
    // do write and read numbers, so the check has something to look at.
    for module in [
        "bucket_file.rs",
        "column_file.rs",
        "deleted_rows.rs",
        "description_file.rs",
        "log.rs",
        "store_list.rs",
        "table_list.rs",
    ] {
        let path = files
            .iter()
            .find(|path| path.file_name().is_some_and(|name| name == module))
            .unwrap_or_else(|| panic!("{module} is not among the files"));
        let source = fs::read_to_string(path).expect("the file is read");
        assert!(source.contains(".to_le_bytes()"), "{module}");
        assert!(source.contains("::from_le_bytes("), "{module}");
    }

    let mut problems = Vec::new();
    for path in &files {
        let source = fs::read_to_string(path).expect("the file is read");
        for problem in problems_in(&source) {
            problems.push(format!("{}: {problem}", path.display()));
        }
    }
    assert_eq!(problems, Vec::<String>::new());

    // The column, which the column file writes and reads, is among the
    // files that were checked.
    assert!(files
        .iter()
        .any(|path| path.file_name().is_some_and(|name| name == "column.rs")));
}
