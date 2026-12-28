Part of milestone <N>. The plan is in `docs/milestone-<N>.md`. Follow `docs/code-layout.md`.

<What this issue adds, and why, in two to four sentences. Say what a user of the store or the program can do afterwards that they could not do before. Leave out how to build it, unless a choice was already made in the milestone page; then name the choice.>

<Only if another issue must be merged first:>
Depends on #<number>.

## Done when
- <Behaviour, one line each. Each line is something a reviewer can check by reading the change and running the project's commands. Name the function, the option, the file or the message.>
- <What happens when it goes wrong: the error, the exit code, what is left on disk.>
- Unit tests cover <the cases, named: the usual one, the edges, the failures>.
- End-to-end test: `e2e/tests/<name>.rs` <does what, through the public interface, and what it checks>.
- `README.md` says <what a user must know about the new behaviour>.
- `README.md` and `docs/code-layout.md` describe the code as it is after this change.
- Nothing under `.github/`, `.sandcastle/`, `cpp/`, `python/`, `simulation/`, `data/` or `results/` is changed.

<Only if there is something the reviewer cannot check before the pull request exists:>
Notes, not lines for the review:
- <For example: CI on the pull request checks macOS and Windows.>
