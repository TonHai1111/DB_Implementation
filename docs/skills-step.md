# Skills for the work

The short step between milestones 2 and 3 of the [milestones](milestones.md).
Drafted by Claude on 2026-12-27 at Hai's request. Hai read the list of
skills the same day and asked for two more, which are skills 6 and 7 below.

State: done on 2026-12-27. The seven issues are #76 to #82 on GitHub, grouped
under the milestone "Skills for the work". All seven skills are built and
merged. How it went is at the end of this page.

## The goal

Hai asked for it on 2026-12-27: the agent should not work out again, on every
task, how to run the tests or read a log.

A skill is a short page of instructions, with small scripts next to it, that
the agent loads when a task calls for it. After this step the agent does seven
routine things the same way every time, from one line of request, and a
person can run the same scripts by hand.

This step adds nothing to the stores. It changes no Rust code, no test and no
CI job.

## Why it is needed

Each of these was worked out by hand during milestones 1 and 2, some of them
several times:

- There is no Rust toolchain on the work machine. Every test run was a long
  container command typed from memory.
- A factory run ends in one of several ways: merged, a draft with findings,
  or left open because GitHub cancelled a job. Each needs a different next
  step.
- GitHub cancelled macOS jobs for lack of a machine about ten times on
  2026-12-27. Telling that from a real failure, and starting the job again,
  was done by hand until a script did it.
- The issues of two milestones were written from scratch, and one rule was
  learned the hard way: a "Done when" line must be something the reviewer can
  check before the pull request exists.

## Choices

Claude recommends these. Hai read this page on 2026-12-27 and decided the
row "Who merges" the same day.

| Question | Choice | Why |
| -------- | ------ | --- |
| Where the skills live | In this repository, under `.claude/skills/`, one folder per skill: a page `SKILL.md` and a folder `scripts/`. | Claude Code loads skills from that folder in the project it is opened in. They are versioned with the code they describe. |
| Who writes them | Claude, in ordinary pull requests. Not the factory. | A skill must be tried on the work machine, with its container, `gh` and the factory. The factory's own container has none of these. |
| Who merges | Claude merges the pull request of a skill once its CI has passed and its test by a fresh agent worked (Hai, 2026-12-27). | Hai has little time on the days this step is built, and a skill changes no code of the stores. |
| How a skill is tested | It is used for a real task by a fresh agent that has only the skill and one line of request. What the agent did goes into the pull request. | A skill that only its author can follow is not a skill. The end-to-end rule of this project, applied to instructions. |
| Where the commands come from | A script reads the check and test commands from `.sandcastle/factory.json`. It does not repeat them. | One place for the commands, so the skill cannot drift from what the factory and CI run. |
| With or without a container | A script uses `cargo` directly when it is installed, and the factory's container when it is not. | The same script then works on the work machine, in the factory's container and in CI. |
| What a skill may not hold | No password, key, token, account name or private path. The mini factory is found as the folder next to this one, or by a variable the user sets. | This repository is public and the mini factory is not. |
| Agents | None in this step. | A skill is enough for all seven jobs. An agent of its own is worth it only when a job needs its own tools or its own model. |

## The skills

Seven, in the order they are written. Each is one pull request. Hai asked
for skills 6 and 7 on 2026-12-27.

| # | GitHub | Skill | What the agent can do with it | Scripts |
| - | ------ | ----- | ----------------------------- | ------- |
| 1 | #76 | `run-tests` | Run all checks as the factory does, the end-to-end tests, the tests of one crate, or one test by name, and report what failed with the failing output. | `run.sh`: runs any `cargo` command directly or in the container. `checks.sh`: runs the commands of `factory.json`. |
| 2 | #77 | `run-bench` | Build the performance program in release mode, run it for the three load patterns at the sizes CI uses or at given sizes, and set the table next to the numbers in the milestone pages. | `bench.sh` |
| 3 | #78 | `read-ci` | Say, for a pull request or for `main`, which jobs passed, which really failed and which GitHub cancelled; show the end of a failed job's log; start cancelled jobs again, a limited number of times. | `ci-state.sh`, `rerun-cancelled.sh` |
| 4 | #79 | `run-factory` | Take one issue through the mini factory to a merged pull request: check that the project names a factory release, run the issue, wait, start cancelled jobs again, bring `main` up to date. It says when to stop and ask: a draft, a real failure, a change to CI or to the factory's settings. | `run-issue.sh`, `watch-pr.sh` |
| 5 | #80 | `write-issues` | Turn the rows of a milestone page into GitHub issues the factory can build: the parts of an issue, a "Done when" list that names an end-to-end test and that a reviewer can check before the pull request exists, the label, the GitHub milestone, the order. | A template of an issue. |
| 6 | #81 | `sort-findings` | Read what the reviewer left open on a factory pull request and sort each finding: small, which goes back to the factory as a comment, or a decision, which goes to Hai. It gives the reason for each, and the text of the comment for the small ones. | `findings.sh`: prints the reviewer's verdict and open findings of a pull request. |
| 7 | #82 | `report-status` | Say in a few lines where the work stands: which issues of the milestone are merged, open or stopped, which pull requests wait for Hai, the state of CI on `main`, what is running now and what comes next. For a short check-in. | `status.sh` |

The scripts of skills 3 and 4 exist today as working drafts outside the
repository. They were written and used during milestone 2.

`sort-findings` holds Hai's rule of 2026-12-27: a small finding of the
reviewer is sent back to the factory as a comment on the pull request,
without asking first. The skill says what counts as small: the reviewer finds
the code otherwise right, and the fix is local, such as a test, a message or
an edge case. These still go to Hai: a finding that questions the design or
the wording of the issue, a change to CI or to the factory's settings, and a
finding that comes back after it was sent back once. `run-factory` uses
`sort-findings` when a pull request is left open.

## What changes in the repository

- `.claude/skills/` with the seven folders.
- `docs/code-layout.md` gets the folder in its tree and a short section on
  what a skill is and when one is added or changed.
- `README.md` gets a row for the folder.

## When it is done

- The seven skills are merged.
- Each was used once by a fresh agent for a real task, and the pull request
  says what happened.
- `docs/code-layout.md` and `README.md` describe the folder.
- The state on this page and in [`milestones.md`](milestones.md) is updated.

## How it went

The seven skills were written on 2026-12-27, right after milestone 2, each in
its own pull request: #86, #87, #88 and the four that followed. Each was
used by a fresh agent that had only the skill's page and one line of
request.

- **Every test changed its skill.** No agent failed its task, and every one
  named places where the page had made it guess: a script path that did
  not work when copied, a word that was not explained, a case the page did
  not cover. Those were fixed before the merge. A page that its writer
  finds clear is not yet clear.
- **The real run found a real fault.** The test of `run-factory` was a real
  run, of issue 65. It went well until GitHub cancelled a macOS job; then
  the script could not find its sister script, because it looked for it by
  a path from the wrong folder. Tests by hand had not reached that line.
- **Two faults were found by using a skill on the day's work.**
  `rerun-cancelled.sh` was started on `main`, and a merge arrived while it
  waited; it would have started the jobs of the old run again. The check
  for a running factory matched nothing, because the factory is not
  started the way the script assumed.
- **A skill found a fault outside itself.** The test of `write-issues`
  checked issue 68 and found two lines in its "Done when" list that a
  reviewer cannot tick before the pull request exists, the fault that made
  issue 38 end as a draft. The issue was corrected before the factory
  reached it.
- **The factory keeps the skills current.** The pull request of issue 65
  added a crate, and its agent added the crate to the page of `run-tests`
  without being asked, by the rule in `docs/code-layout.md`.

## Not in this step

- Skills for the comparison and for the columnar database. They are written
  when those milestones show what is repeated.
- Any change to the mini factory. An idea for it becomes an issue there.
- Hooks or settings that run something without being asked.
