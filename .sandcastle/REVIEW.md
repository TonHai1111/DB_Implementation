# Review rules for this project

The factory's reviewer reads these together with its own general rules.

- The change follows `docs/code-layout.md`: where crates, modules and each kind of test go, and which crate may use which.
- `docs/code-layout.md` still describes the code after the change. A change that adds, moves, renames or removes a crate, a module, a test folder or a check command updates that page in the same pull request.
- Every new public function has a unit test.
- A bug fix comes with a test that fails without the fix.
- Nothing under `cpp/`, `python/`, `simulation/`, `data/` or `results/` is changed, unless the issue asks for it.
- No new dependency without a line in the pull request saying why.
