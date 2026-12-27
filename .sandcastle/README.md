# .sandcastle

This folder tells mini-factory how to check this project. mini-factory takes
one GitHub issue at a time through an agent's implementation, this project's
own checks, an independent review and a pull request. A person merges,
unless `merge` below says the factory may.

| File | What it is |
| ---- | ---------- |
| `factory.json` | The commands that check this project. |
| `Dockerfile` | Optional. Adds this project's tools to the agent's container. |
| `REVIEW.md` | Optional. Review rules for this project. |
| `.gitignore` | Keeps the factory's logs and working copies out of git. |

`factory.json`:

| Field | Meaning |
| ----- | ------- |
| `baseBranch` | The branch pull requests go to. This file is read from that branch. |
| `issueLabel` | Only open issues with this label are picked up. |
| `setup` | Commands run once in the container before the agent starts. |
| `checks` | Build, lint and unit tests. Each must exit with code 0. |
| `e2e` | End-to-end tests quick enough to run in the container. |
| `merge` | Who merges: `"person"` (default) or `"factory"`. With `"factory"` no person reads a change before it merges. |
| `ci.endToEnd` | Names of the CI jobs that run the end-to-end tests on every pull request. |
| `ci.deploy` | Names of the CI jobs that deploy, and check the deploy, after a merge. |

Rules that matter when editing it:

- Every command must really work in the container. Try it before writing it
  down.
- A change here takes effect once it is merged into the base branch.
- CI should run the same commands. CI is the gate an agent cannot influence.
- An issue needs the label and a "Done when" section to be picked up.

Nothing secret belongs in this folder.
