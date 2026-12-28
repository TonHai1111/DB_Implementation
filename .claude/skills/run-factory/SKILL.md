---
name: run-factory
description: Take one GitHub issue of this project through the mini factory to a merged pull request - check that a run can start, run the issue, wait for CI, start cancelled jobs again, and know when to stop and ask Hai. Use it when asked to run the factory, build an issue, continue a milestone, or look after a factory pull request that is still open.
---

# Run one issue through the mini factory

The mini factory is a separate program. It takes an issue with the label
`factory`, has an agent write the change in a container, runs the project's
commands, has a second agent review it, opens a pull request, waits for CI
and merges. This project lets the factory merge its own pull requests.

Three scripts in `.claude/skills/run-factory/scripts/`; the paths below are
from the root of the repository. They need the skill `read-ci`.

| To do | Command |
| ----- | ------- |
| Check that a run can start; changes nothing | `.claude/skills/run-factory/scripts/ready.sh` |
| Take one issue to the end | `.claude/skills/run-factory/scripts/run-issue.sh 65` |
| Look after a factory pull request that is still open | `.claude/skills/run-factory/scripts/watch-pr.sh 59` |

The factory is looked for in the folder `mini-factory` next to this
repository. The variable `MINI_FACTORY` names another place.

## The order of work

1. Run `ready.sh` before the first issue of a session. Go on only when its
   last line is `READY`.
2. Run `run-issue.sh <issue>` **in the background**. It takes from ten
   minutes to more than an hour: the agents work, CI runs on three systems,
   and macOS machines are often not free. Wait until the command has
   ended. Do not start it a second time, and do nothing in the repository
   meanwhile.
3. Read the end of its output. The last line begins with `RESULT:`; act by
   the table below.
4. Check that the issue is closed (`gh issue view <issue>`), then start the
   next issue.

**One issue at a time.** The factory works in the main checkout of the
repository. Never start a second run while one is going, and do not change
branches or files in the main checkout during a run. Do your own work in a
git worktree.

Issues are run in the order of their numbers unless the milestone page says
otherwise. An issue without the label `factory` is not for the factory:
`run-issue.sh` refuses it. Such an issue is written by Claude and merged by
Hai.

## How a run ends

| `RESULT:` | Exit code | What to do |
| --------- | --------- | ---------- |
| `pull request N is merged` | 0 | Go on with the next issue. The script has already brought `main` up to date. |
| `pull request N is a draft` | 3 | The reviewer left findings open after its last review. Use the skill `sort-findings`: small findings go back to the factory, the others go to Hai. |
| `... a CI job really failed and the factory did not fix it` | 1 | Stop. The reason is printed above the line. Report it to Hai. |
| `... GitHub cancelled jobs again and again` | 4 | Nothing is wrong with the change. Run `watch-pr.sh N` again later. |
| `... CI passed, and the factory did not merge it` | 5 | Read the factory's reason in the lines above. See "When the factory will not merge". |
| `issue N has no pull request` | 5 | The run stopped early. Read why in the lines above, and report it. |
| `not started: ...` | 2 | The line says what is missing. Nothing was changed. |

The scripts start jobs again that GitHub cancelled, without asking, and
never a job that really failed.

If the last line does not begin with `RESULT:`, a script broke; that is a
fault of the skill, not of the change. Look at the pull request with
`gh pr view <N>`. If it is open and not a draft, `watch-pr.sh <N>` carries
on from there. Report the broken script as well.

## Reading the factory's own lines

The scripts pass on what the factory prints. Some of it needs a word:

- `Review verdict after 2 review(s): approve` gives the number of reviews.
  `The reviewer asked for changes (1 finding(s))` before it means the first
  review had findings and the factory's agent answered them. What the
  findings were is in the pull request; `findings.sh` of the skill
  `sort-findings` prints them.
- `CI passed (7 check(s) ...)` followed by `CI is not fully green:
  check-macos (cancel)` is not a contradiction worth reporting: no job
  failed, and a job was cancelled. The script then starts it again.
- `Not merging it. Over to a person` and a comment on the pull request that
  it is "left for a person" are the factory's words for every case it does
  not merge. They are not a request to merge by hand. Follow the table
  above.
- `gh pr checks` shows a cancelled job as `fail`. Use `ci-state.sh` of the
  skill `read-ci`, which tells the two apart.

## When the factory will not merge

The factory merges only when all of this holds: the pull request is not a
draft; every CI job passed; the end-to-end job ran; the final commit was
reviewed and approved; no comment of a person is unanswered; there is no
conflict; and the change touches neither `.github/` nor `.sandcastle/`.

- A change to `.github/` or `.sandcastle/` is always left for a person.
  Tell Hai that the pull request waits for a merge by hand. Do not merge it.
- A draft stays a draft after the factory fixed its findings. Once the
  findings are answered: `gh pr ready N`, then `watch-pr.sh N`.
- "Unanswered comment": the factory answers comments in `watch`. Run
  `watch-pr.sh N` again.

## When to stop and ask Hai

- A draft whose findings are not small, by the rule in `sort-findings`.
- A real failure that the factory did not fix in its three rounds.
- Any change to `.github/` or `.sandcastle/`.
- A finding that comes back after it was sent back once.
- Anything that would change the factory itself, the release this project
  names in `.sandcastle/factory.json`, or the settings of the repository.

Do not merge a factory pull request by hand, do not edit its branch, and do
not close it, unless Hai says so. Hand it back to the factory with
`watch-pr.sh`, or ask.

## What to report after a run

The issue and pull request by their GitHub numbers; how many reviews it
took and what the reviewer asked for, if anything; whether a job was
started again; and how it ended. Three or four lines.
