# Data

Only small inputs are stored here.

| Folder | Contents |
| --- | --- |
| `pli/` | IB-Tree metadata (`ibTreeMD*.dat`), PLI metadata (`PLImeta*.dat`), a bucket list extracted from the NYC taxi data (`listBuckets.txt`) and zone maps (`ZoneMaps_100_200.txt`). |
| `imprints/` | Column-imprint outputs and their length information. |

## Datasets that are not stored here

- **NYC taxi data.** The experiments load the trips into PostgreSQL with the
  scripts from <https://github.com/toddwschneider/nyc-taxi-data>. A zipped
  snapshot of that repository (March 2017) used to be committed under
  `Python/Experiments/Datasets/`; it was removed from the tree and is still
  in the git history.
- **HEP data.** The `BigDataTest` database and the
  `DYJetsToLL_M_50_HT_100to200_13TeV` Avro files used by the HEP experiments.
- **Derived bucket lists.** Several scripts and the C++ driver read files
  such as `listBuckets_sorted_2.txt`, `listBuckets_sorted_4.txt` or
  `BigData_listBuckets_sorted_4.txt`. These are produced by
  `python/experiments/Prepare_data.py` and are not in the repository.
