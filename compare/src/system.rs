//! What a run cost, asked from the system: the bytes on disk, the bytes the
//! process wrote and the most memory it used.
//!
//! The bytes on disk are measured on every system. The other two are read
//! from Linux, from `/proc/self/io` and `/proc/self/status`. On another
//! system, or when the file cannot be read, there is no number: `None`,
//! which the table prints as "not measured".

use std::fs;
use std::io;
use std::path::Path;

/// The sizes of all files in `folder` and in the folders inside it,
/// together, in bytes. Each file is asked for its own size: the size is not
/// taken from the listing of the folder, which may be behind. A folder that
/// is not there holds nothing: 0.
pub(crate) fn bytes_on_disk(folder: &Path) -> Result<u64, String> {
    let failed = |error: io::Error| format!("the size of the folder {}: {error}", folder.display());
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(failed(error)),
    };
    let mut bytes = 0;
    for entry in entries {
        let path = entry.map_err(failed)?.path();
        let metadata = fs::metadata(&path).map_err(failed)?;
        bytes += if metadata.is_dir() {
            bytes_on_disk(&path)?
        } else {
            metadata.len()
        };
    }
    Ok(bytes)
}

/// How the bytes written and the memory of this process are asked for.
#[derive(Clone, Copy)]
pub(crate) struct Meter {
    /// The bytes this process has written so far, or `None`.
    pub(crate) bytes_written: fn() -> Option<u64>,
    /// The most memory this process has used so far, in bytes, or `None`.
    pub(crate) most_memory: fn() -> Option<u64>,
}

impl Meter {
    /// Asks the system: for a process that runs one store.
    pub(crate) const SYSTEM: Meter = Meter {
        bytes_written,
        most_memory,
    };

    /// Measures nothing: for a process that runs several stores, where the
    /// numbers of one cannot be told from those of the others.
    pub(crate) const NOTHING: Meter = Meter {
        bytes_written: || None,
        most_memory: || None,
    };
}

/// The bytes this process has written so far, or `None` when that is not
/// measured. See [`written_in`] for what is counted.
pub(crate) fn bytes_written() -> Option<u64> {
    written_in(&proc_file("io")?)
}

/// The most memory this process has used so far, in bytes, or `None` when
/// that is not measured. See [`most_memory_in`] for what is counted.
pub(crate) fn most_memory() -> Option<u64> {
    most_memory_in(&proc_file("status")?)
}

/// The text of `/proc/self/<name>` on Linux. `None` on another system, and
/// when the file cannot be read.
fn proc_file(name: &str) -> Option<String> {
    if cfg!(target_os = "linux") {
        fs::read_to_string(format!("/proc/self/{name}")).ok()
    } else {
        None
    }
}

/// The bytes written, from the text of `/proc/self/io`: the line `wchar`,
/// the bytes the process handed to the system in its write calls. They are
/// counted when they are handed over, whether or not they have reached the
/// disk, and whatever they were written to. `None` when the line is not
/// there or is not a number.
pub(crate) fn written_in(text: &str) -> Option<u64> {
    value_of(text, "wchar:")?.parse().ok()
}

/// The most memory used, in bytes, from the text of `/proc/self/status`:
/// the line `VmHWM`, the highest amount of memory the process had in use at
/// one time, which Linux gives in units of 1024 bytes. `None` when the line
/// is not there or is not such a number.
pub(crate) fn most_memory_in(text: &str) -> Option<u64> {
    let kibibytes = value_of(text, "VmHWM:")?.strip_suffix("kB")?;
    kibibytes.trim().parse::<u64>().ok()?.checked_mul(1024)
}

/// What stands after `name` on the line of `text` that starts with it.
fn value_of<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|line| line.strip_prefix(name))
        .map(str::trim)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `/proc/self/io` as Linux prints it.
    const IO: &str = "\
rchar: 2075
wchar: 123456789
syscr: 7
syscw: 3
read_bytes: 0
write_bytes: 4096
cancelled_write_bytes: 0
";

    /// Some lines of `/proc/self/status` as Linux prints it.
    const STATUS: &str = "\
Name:\tpli-compare
Umask:\t0022
State:\tR (running)
VmPeak:\t  230000 kB
VmSize:\t  220000 kB
VmHWM:\t   12340 kB
VmRSS:\t    9000 kB
Threads:\t1
";

    #[test]
    fn the_bytes_written_are_the_line_wchar_of_the_io_file() {
        assert_eq!(written_in(IO), Some(123_456_789));
        assert_eq!(written_in("wchar: 0\n"), Some(0));
    }

    #[test]
    fn an_io_file_without_the_line_or_without_a_number_gives_nothing() {
        assert_eq!(written_in(""), None);
        assert_eq!(written_in("rchar: 5\nwrite_bytes: 7\n"), None);
        assert_eq!(written_in("wchar: many\n"), None);
        assert_eq!(written_in("wchar: -1\n"), None);
        assert_eq!(written_in("wchar:\n"), None);
    }

    #[test]
    fn the_most_memory_is_the_line_vmhwm_of_the_status_file_in_bytes() {
        assert_eq!(most_memory_in(STATUS), Some(12_340 * 1024));
        assert_eq!(most_memory_in("VmHWM:\t0 kB\n"), Some(0));
    }

    #[test]
    fn a_status_file_without_the_line_or_without_a_number_gives_nothing() {
        assert_eq!(most_memory_in(""), None);
        assert_eq!(most_memory_in("VmPeak:\t  230000 kB\n"), None);
        assert_eq!(most_memory_in("VmHWM:\t   much kB\n"), None);
        // Another unit is not guessed at.
        assert_eq!(most_memory_in("VmHWM:\t   12340\n"), None);
        assert_eq!(most_memory_in("VmHWM:\t   12 MB\n"), None);
        // A number too large for bytes is not cut.
        assert_eq!(most_memory_in(&format!("VmHWM:\t{} kB\n", u64::MAX)), None);
    }

    #[test]
    fn this_process_is_measured_on_linux_and_nowhere_else() {
        if cfg!(target_os = "linux") {
            // Where the files can be read, they hold the lines.
            if let Ok(text) = fs::read_to_string("/proc/self/io") {
                assert_eq!(bytes_written().is_some(), written_in(&text).is_some());
            }
            if fs::read_to_string("/proc/self/status").is_ok() {
                assert!(most_memory().expect("the line VmHWM") > 0);
            }
        } else {
            assert_eq!(bytes_written(), None);
            assert_eq!(most_memory(), None);
        }
    }

    #[test]
    fn the_bytes_on_disk_are_the_sizes_of_all_files_also_in_folders_inside() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        assert_eq!(bytes_on_disk(folder.path()), Ok(0));
        fs::write(folder.path().join("one"), [0; 10]).expect("write");
        fs::write(folder.path().join("empty"), []).expect("write");
        fs::create_dir(folder.path().join("inside")).expect("a folder");
        fs::write(folder.path().join("inside").join("two"), [0; 2_000]).expect("write");
        assert_eq!(bytes_on_disk(folder.path()), Ok(2_010));
        // A folder that is not there holds nothing.
        assert_eq!(bytes_on_disk(&folder.path().join("missing")), Ok(0));
    }
}
