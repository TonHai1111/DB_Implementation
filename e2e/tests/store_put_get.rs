//! The portable store as a program uses it: open it on a folder, put keys,
//! get them back.

use pli_local::Store;

#[test]
fn keys_put_into_a_store_come_back_and_a_missing_key_gives_none() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open(folder.path().join("store")).expect("open the store");

    let entries: [(u64, &[u8]); 4] = [
        (0, b"zero"),
        (42, b"forty-two"),
        (1_000_000, b""),
        (u64::MAX, b"the highest key"),
    ];
    for (key, value) in entries {
        store.put(key, value).expect("put");
    }

    for (key, value) in entries {
        assert_eq!(store.get(key).expect("get"), Some(value.to_vec()));
    }
    assert_eq!(store.get(7).expect("get"), None);

    store.close().expect("close the store");
}
