use std::fs;

use pli_engine::{read_bucket_file, write_bucket_file, Bucket, BucketFileError};

#[test]
fn a_bucket_is_written_to_a_file_and_read_back_and_damage_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("bucket-1");

    let mut bucket = Bucket::new(4);
    bucket.insert(30, 1, b"thirty").expect("room");
    bucket.insert(10, 2, b"").expect("room");
    bucket.insert(30, 3, b"thirty, newer").expect("room");
    bucket.delete(10, 4).expect("room");

    write_bucket_file(&path, &bucket).expect("the file is written");
    let read: Bucket = read_bucket_file(&path).expect("the file is read");
    assert_eq!(read.entries(), bucket.entries());
    assert_eq!(read.interval(), bucket.interval());
    let newest = read.get(&30).expect("an entry");
    assert_eq!(newest.value(), Some(&b"thirty, newer"[..]));
    assert_eq!(newest.sequence(), 3);
    assert!(read.get(&10).expect("an entry").is_delete());

    // A bucket file is never changed: a second write to the path fails.
    assert!(write_bucket_file(&path, &bucket).is_err());

    let whole = fs::read(&path).expect("the file is there");

    let missing = read_bucket_file::<u64>(folder.path().join("missing"));
    assert!(matches!(missing, Err(BucketFileError::Io(_))));

    let cut = folder.path().join("cut");
    fs::write(&cut, &whole[..whole.len() - 3]).expect("written");
    assert!(matches!(
        read_bucket_file::<u64>(&cut),
        Err(BucketFileError::Truncated)
    ));

    let mut bytes = whole.clone();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    let damaged = folder.path().join("damaged");
    fs::write(&damaged, &bytes).expect("written");
    assert!(matches!(
        read_bucket_file::<u64>(&damaged),
        Err(BucketFileError::ChecksumMismatch)
    ));

    let mut bytes = whole.clone();
    bytes[0] ^= 1;
    let other = folder.path().join("other");
    fs::write(&other, &bytes).expect("written");
    assert!(matches!(
        read_bucket_file::<u64>(&other),
        Err(BucketFileError::BadMarker)
    ));

    let mut bytes = whole;
    bytes[8] = 4;
    let newer = folder.path().join("newer");
    fs::write(&newer, &bytes).expect("written");
    assert!(matches!(
        read_bucket_file::<u64>(&newer),
        Err(BucketFileError::UnknownVersion(4))
    ));
}
