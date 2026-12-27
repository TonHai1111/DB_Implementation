# Review rules for this project

The factory's reviewer reads these together with its own general rules.

- The change follows `docs/code-layout.md`: where crates, modules and each kind of test go, and which crate may use which.
- `docs/code-layout.md` still describes the code after the change. A change that adds, moves, renames or removes a crate, a module, a test folder or a check command updates that page in the same pull request.
- Every new public function has a unit test.
- Every change in behaviour has an end-to-end test in `e2e/tests/` that covers it, not only unit tests. If the issue says it changes no behaviour, check that this is true.
- The CI job named `e2e` keeps its name and still runs `cargo test -p pli-e2e`.
- A bug fix comes with a test that fails without the fix.
- Nothing under `cpp/`, `python/`, `simulation/`, `data/` or `results/` is changed, unless the issue asks for it.
- No new dependency without a line in the pull request saying why.
