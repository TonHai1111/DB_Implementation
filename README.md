# DB_Implementation

Research code for write-optimized, approximately sorted indexing: data is
grouped into buckets whose key ranges are nearly sorted, the buckets are
written out as they fill, and an interval B-tree over the bucket ranges
replaces the sort-merge phase of an LSM tree.

## Papers

| Paper | Venue | DOI |
| --- | --- | --- |
| PLI: Augmenting Live Databases with Custom Clustered Indexes | SSDBM 2017 | [10.1145/3085504.3085582](https://doi.org/10.1145/3085504.3085582) |
| PLI+: Efficient Clustering of Cloud Databases | Distributed and Parallel Databases, 2018 | [10.1007/s10619-018-7252-2](https://doi.org/10.1007/s10619-018-7252-2) |
| On Lowering Merge Costs of an LSM Tree (Min-Max) | SSDBM 2021 | [10.1145/3468791.3468820](https://doi.org/10.1145/3468791.3468820) |
| LDI: Learned Distribution Index for Column Stores | IEEE BigData 2021 | [10.1109/BigData52589.2021.9671318](https://doi.org/10.1109/BigData52589.2021.9671318) |

The publisher PDFs are not redistributable, so they are kept out of the
repository (`/*.pdf` and `papers/` are ignored).

## Layout

| Folder | Contents |
| --- | --- |
| `engine/` | Rust crate `pli-engine`, the storage engine of the key-value stores in the roadmap. So far it holds the key `Interval` type and the `Bucket`, where entries wait in memory in arrival order, up to a capacity, before they are written to disk, and the bucket file: `write_bucket_file` writes a bucket to a file once, and `read_bucket_file` reads it back or refuses a file that is damaged. The file has a marker, a format version, the entries and a CRC-32 checksum; the function `crc32` is public, so the stores use the same checksum for their own files. It also holds the `IntervalIndex`, which records the key interval of each bucket under its `BucketId` and lists the buckets whose interval overlaps a given one, in ascending order of id. Inside it is a plain list for now; the IB-Tree replaces it later. |
| `local/` | Rust crate `pli-local`, the portable key-value store: `Store` with `open`, `open_with`, `put`, `get`, `scan` and `close`, its `Error`, and `Options` with `bucket_capacity`, the number of entries a bucket holds (1000 by default). Every entry gets the next sequence number and goes into an open bucket in memory. A full bucket is written into the store's folder as one bucket file named by its bucket id (`bucket-000001`, `bucket-000002`, ...), and its key range goes into an `IntervalIndex`. `get` looks in the open bucket and in the bucket files the index names for the key, and returns the value with the highest sequence number, so a key that is put again returns its newest value, wherever the old and the new one are. `scan` takes an `Interval` of keys, both ends included, and returns the entries whose keys are in it as pairs of key and value, sorted by key, one per key with its newest value; it reads the open bucket and the bucket files the index names for the range, and a range with no keys gives an empty list. The crate exports `Interval` from `pli-engine`, so a user of the store needs only `pli-local`. An old value stays on disk until buckets are merged in a later milestone. `close` writes the open bucket as a bucket file, if it holds entries, and then the file `store-list`: a marker, a format version, the next bucket id, the next sequence number, every bucket file with its id and key range, and a CRC-32 checksum, all numbers of fixed size and little-endian; the format is described at the top of `local/src/store_list.rs`. `open` on a folder with that list gives the closed store back: it builds the index from the list without reading a bucket file, and goes on with the bucket ids and sequence numbers where the store stopped. `open` on an empty or missing folder makes a new store. `open` returns an error and changes nothing in the folder when the folder holds bucket files but no list, when the list is damaged, cut short or of an unknown version (`StoreListError`), and when the list names a bucket file that is missing. Data is safe after `close` has returned; a store that is dropped, or whose program ends, without `close` loses what was written since it was opened. Crash recovery is a later milestone. |
| `e2e/` | Rust crate `pli-e2e`, the end-to-end tests. So far it holds a smoke test of the engine, a test of the bucket, a test of the bucket file, a test of the range index, a put-and-get test of the portable store, a test of the store writing full buckets to disk, a test of keys that are put again, checked against a plain map, a test of scans of key ranges, each compared with the same range of a sorted map, and a test of reopening: write, close, reopen and read everything back, twice, and a damaged list is refused. |
| `cpp/` | C++ system used for the PLI+ and LDI experiments: `PLIDB` (`Put`/`Get`), the in-memory IB+-Tree, the on-disk IB-Tree, and the I/O handler (`Queries/`, `Threads/`, `Buffer/`). `tests/PLIPlus_test.cc` is the experiment driver. |
| `python/pli/` | Python 2 prototype of the same structures: `IBTree`, `IBPlusTree` (including the interval tuning in `reShape`), `PLI`, an `LSMTree` baseline and a `BloomFilter`. |
| `python/experiments/` | Evaluation and data-preparation scripts that drive `python/pli` against PostgreSQL. |
| `simulation/` | Min-Max simulation: sort, window and interval eviction policies, data-distribution generators, and NYC taxi statistics tools. |
| `data/` | Small index metadata and bucket files used by the experiments. See `data/README.md` for the datasets that are not stored here. |
| `results/` | Raw output of the IB-Tree and IB+-Tree experiments. |
| `docs/` | [`roadmap.md`](docs/roadmap.md): the plan for a key-value store and a columnar database built on this code, each in a portable and a cloud version. [`milestones.md`](docs/milestones.md): the milestones in order, and [`milestone-1.md`](docs/milestone-1.md): the first one in detail. [`code-layout.md`](docs/code-layout.md): where the Rust source and tests go. |

## Rust (`engine/`, `local/`, `e2e/`)

The repository root is a Cargo workspace with three crates: `pli-engine` in
`engine/`, `pli-local` in `local/`, and `pli-e2e` in `e2e/`, which holds only
the end-to-end tests. It
needs a stable Rust toolchain with `rustfmt` and `clippy`
(install with [rustup](https://rustup.rs)). Run these from the repository
root:

```bash
cargo build --workspace                      # build
cargo test --workspace --exclude pli-e2e     # unit and integration tests
cargo test -p pli-e2e                        # end-to-end tests
cargo test --workspace                       # all of the tests
```

Every change must also pass the format and lint checks. CI runs them with the
unit and integration tests in the job `check`, and runs the end-to-end tests
in a job of their own, `e2e`:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
```

[`docs/code-layout.md`](docs/code-layout.md) says where source and tests go.

## C++ (`cpp/`)

Linux only. Needs `g++` with C++11, `libpq` and `libpqxx`.

```bash
cd cpp && make
```

This builds `cpp/build/pliplus_test`. The driver clears the page cache with
`sudo`, so it prompts for the sudo password when it runs
(`scripts/clearCache1.sh` and `scripts/clearCache2.sh` do the same by hand).

Settings that used to be hardcoded are in `src/tools/Settings.h` and can be
overridden through the environment:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PLI_PG_CONNINFO` | `dbname=nyc-taxi-data` | libpq connection string of the source database |
| `PLI_DB_NAME` | `taxi146` | name of the PLI database folder |
| `PLI_HISTORY_BUCKETS` | `./listBuckets_sorted_2.txt` | bucket list for the historical initialization of a new IB+-Tree |

## Python (`python/`)

The code is Python 2. The library modules import each other as top-level
names, so `python/pli` has to be on `sys.path`; every script in
`python/experiments` does that by importing `_setup_path` first.

The scripts open their data files by bare name, so run them from the folder
that holds the data:

```bash
cd data/pli && python2 ../../python/experiments/Evaluation_1.py
```

PostgreSQL settings are in `python/experiments/db_config.py`
(`PLI_NYC_TAXI_DB`, `PLI_BIGDATA_DB`, `PLI_DB_USER`, `PLI_DB_HOST`).

## Credentials

No password is stored in the code. Both the C++ driver and the Python scripts
go through libpq, which reads the password from `PGPASSWORD` or `~/.pgpass`.
