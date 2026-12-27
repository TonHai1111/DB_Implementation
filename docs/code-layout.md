# Code layout: where source and tests go

These are the rules for the Rust code in this repository. Every change follows
them, whether a person or an agent writes it.

Agreed 2026-12-27. Built so far: the workspace and the `engine` crate, with
one module, `interval`. Everything else is marked "(later)".

## Keeping this page current

This page must always describe the code as it is on `main`.

- Every change that adds, moves, renames or removes a crate, a module, a test
  folder or a check command updates this page in the same pull request.
- Every pull request is checked against this page. If the code and the page
  disagree after the change, the change is not done.
- A change that needs to break a rule changes the rule here, in the same pull
  request, and says why.
- Things planned but not built are marked "(later)". The mark is removed by
  the pull request that builds them.

## Rust words used here

- **Crate:** one unit that Cargo builds, a library or a program. It has its own
  `Cargo.toml` and its own `src/` folder.
- **Workspace:** a folder that holds several crates and builds and tests them
  together. Its root `Cargo.toml` only lists the member crates.
- **Module:** a named part inside a crate, normally one file.

## Top level

One repository, one Cargo workspace at the root.

```
Cargo.toml     the workspace file: lists the member crates, nothing else
Cargo.lock     exact dependency versions, shared by all crates, committed
engine/        crate pli-engine: key intervals now; buckets, IB-Tree,
               IB+-Tree and file format (later)
local/         crate pli-local: the portable store          (later)
cloud/         crate pli-cloud: the distributed layer       (later)
e2e/           crate pli-e2e: end-to-end tests only          (later)
docs/          the roadmap and this file
.github/       the CI workflow (workflows/ci.yml)
cpp/ python/ simulation/ data/ results/    the papers' research code
```

- A crate is added only by the issue that first needs it. Until then the
  workspace has one member, `engine/`.
- The research code is reference material. Rust work does not change anything
  under `cpp/`, `python/`, `simulation/`, `data/` or `results/`.
- `/target/` (Cargo's build output) is never committed.

## Which crate may use which

```
pli-local  ─┐
            ├─>  pli-engine
pli-cloud  ─┘
pli-e2e    ──>  all of the above
```

- `pli-engine` uses no other crate of this workspace, and has no network code.
- `pli-local` and `pli-cloud` use `pli-engine` through its public functions
  only. The engine never uses them.
- Nothing uses `pli-e2e`.

## Inside one crate

```
engine/
  Cargo.toml
  src/
    lib.rs         declares the modules and the public API; little logic
    interval.rs    one module per concept, one file per module
    bucket.rs      (later)
    ib_tree.rs     (later)
  tests/
    interval.rs    integration tests, one file per behaviour
    put_get.rs     (later)
    data/          small test inputs (later)
  benches/         performance measurements (later)
```

- One concept, one file. When a file grows past what can be read in one
  sitting, it becomes a folder (`ib_tree/mod.rs` plus parts).
- Only what another crate needs is marked `pub`. Everything else stays private.

## The three kinds of test

| Kind | Where it lives | What it may use | What it proves |
| ---- | -------------- | --------------- | -------------- |
| Unit | In the same file as the code, in a `#[cfg(test)] mod tests` block at the bottom | Anything in that crate, private items included | One function or type does what it should |
| Integration | `<crate>/tests/*.rs` | Only the crate's public API, as another crate would | The crate works as a whole from outside |
| End-to-end | `e2e/tests/*.rs` | Several crates together, used the way a user would | The stores work as products: write, restart, read back; several nodes |

Rules for all of them:

- Every new public function comes with a unit test, and the test is written
  before the code.
- A behaviour a user of the crate relies on gets an integration test.
- A bug fix starts with a test that fails because of the bug.
- A test that writes files uses a temporary folder and never the repository.
- Test inputs in git stay small (a few kilobytes). Large datasets are not
  committed; see `data/README.md`.
- Unit and integration tests are fast and need nothing outside the machine: no
  network, no database, no container.

## Commands

The fast checks, run on every change by the factory and by CI (job `check`
in `.github/workflows/ci.yml`, on every pull request and every push to
`main`):

```
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Once `e2e/` exists, the end-to-end tests run apart from the fast checks, in
their own CI job named `e2e`:

```
cargo test --workspace --exclude pli-e2e     the fast checks
cargo test -p pli-e2e                        the end-to-end job
```

## Not settled yet

- The crate names `pli-local`, `pli-cloud` and `pli-e2e` are proposed. They
  can still change before the first issue uses them. `pli-engine` is in use.
- Where benchmarks against the research code live, and how they are run.
