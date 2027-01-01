use pli_local::{Error, Store};

#[test]
fn a_program_opens_a_store_writes_and_reads_it() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");

    let store = Store::<u64>::open(folder.path())?;
    store.put(1, b"one")?;
    store.put(2, b"two")?;
    store.put(1, b"uno")?;

    assert_eq!(store.get(&1)?, Some(b"uno".to_vec()));
    assert_eq!(store.get(&2)?, Some(b"two".to_vec()));
    assert_eq!(store.get(&3)?, None);
    store.close()
}

#[test]
fn open_reports_a_folder_it_cannot_create_as_an_error() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let file = folder.path().join("taken");
    std::fs::write(&file, b"not a folder").expect("write a file");

    let error: Box<dyn std::error::Error> = match Store::<u64>::open(&file) {
        Ok(_) => panic!("a file is not a folder"),
        Err(error) => Box::new(error),
    };
    assert!(!error.to_string().is_empty());
}
