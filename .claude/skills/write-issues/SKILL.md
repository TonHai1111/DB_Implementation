---
name: write-issues
description: Turn the rows of one of this project's milestone pages into GitHub issues the mini factory can build - the parts of an issue, a "Done when" list a reviewer can check, the end-to-end test, the label, the GitHub milestone and the order. Use it when a milestone was agreed and its issues are to be written, when one more issue is added to a milestone, or when an issue's text is to be checked before the factory runs it.
---

# Write the issues of a milestone

A milestone page in `docs/` has a table with one row for each piece of
work. Each row becomes one GitHub issue. The text of the issue is the
specification: the factory's agent builds what it says, and the reviewer
checks the change against its "Done when" list, line by line. A vague issue
gives a vague change.

Before the issues are written, the milestone page is agreed by Hai. Do not
write issues for a plan that is only a sketch.

## The parts of an issue

The template is `.claude/skills/write-issues/issue-template.md`. Copy it and
fill it in.

1. **Where it belongs**: the milestone and its page, and
   `docs/code-layout.md`, which the agent must follow.
2. **What and why**, in two to four sentences. What can a user do afterwards
   that they could not do before? Leave out how to build it, unless the
   milestone page already made a choice; then name the choice.
3. **"Depends on #N."**, only when another issue must be merged first. One
   line for each such issue.
4. **"## Done when"**, a list. See the rules below.
5. **"Notes, not lines for the review:"**, under the list, only when there
   is something true that the reviewer cannot check.

The title is a short noun phrase that names what is added: "Delete a key",
"The stores must agree". No number, no "Add", no "Implement".

Keep an issue small: one piece of behaviour that can be reviewed in one
sitting. If the "Done when" list grows past about twelve lines, not
counting the sub-lines and the two standing lines at the end, look whether
the row was two issues.

Before writing, read the issues this one builds on, with
`gh issue view <N>`. Until they are built, their text is the only place
that names the options, the exit codes, the files and the tests the new
issue must fit. Use the same names.

## Rules for "Done when"

Each was learned in milestone 1 or 2.

- **A reviewer can check every line before the pull request exists**, by
  reading the change and running the project's commands. A line such as "CI
  passes on macOS" cannot be checked then: the reviewer cannot tick it, and
  the pull request ends as a draft though nothing is wrong. The same holds
  for "the pull request shows ..." and for "no slower than before", when
  nothing says what before was. Put such a thing in the notes under the
  list, not in the list.
- **Every change of behaviour names one end-to-end test with its file**:
  `End-to-end test: e2e/tests/<name>.rs` and what it does and checks. The
  test uses the store or the program as a user would. Unit tests alone are
  not enough (Hai, 2026-12-27).
- **An issue with no behaviour to test says so**: "No end-to-end test:" and
  the reason. This is rare: a document, or a change of CI.
- **Unit tests are named by their cases**: the usual one, the edges, the
  failures.
- **Say what happens when it goes wrong**: the error, the exit code, what
  is left on disk.
- **Name things**: the function, the option, the file, the words of a
  message. "Handles errors well" cannot be checked; "a missing folder gives
  exit code 2 and a message that names the folder" can.
- **The documents**: a line for `README.md` when a user must know something
  new, and always the line that `README.md` and `docs/code-layout.md`
  describe the code as it is after the change.
- **What must not be changed**: the line that begins "Nothing under", as in
  the template. An issue that must change `.github/` or `.sandcastle/`
  leaves that folder out of the line and says "A person merges this
  change", because the factory never merges such a change.

## Check the text

```
.claude/skills/write-issues/scripts/check-issue.sh body.md
.claude/skills/write-issues/scripts/check-issue.sh --issue 66
```

It prints a line that begins with `must:` for each broken rule. A line
that begins with `look:` names something the script cannot judge, such as
a missing line about unit tests in an issue that may not need one: read
the line and decide. It finds only the plainest mistakes, by their words.
It cannot tell whether the issue says the right thing, and it misses a
line that cannot be checked when the line uses other words. So read each
issue once more as the reviewer would, before the pull request exists:
could you tick every line?

## Create the issues

1. Write all the issues of the milestone first, one file each, and read
   them in order. Does each build only on issues before it?
2. Make the GitHub milestone, if it is not there:
   `gh api repos/{owner}/{repo}/milestones -f title="Milestone 4: ..." -f description="..."`.
   The titles that exist: `gh api repos/{owner}/{repo}/milestones --jq '.[].title'`.
   The title on GitHub may differ from the heading of the page; use the one
   on GitHub.
3. Create the issues **in the order they are built**, so that the numbers
   rise in that order:
   `gh issue create --title "<title>" --body-file <file> --milestone "<title of the milestone>" --label factory`.
4. The label `factory` is only for issues the factory builds. An issue that
   Claude writes and Hai merges, such as a change of CI or of the factory's
   container, or a report, gets no label.
5. Write the numbers into the table of the milestone page and into
   `docs/milestones.md`, in a pull request of their own.

An issue is named by its GitHub number, everywhere: "issue 38", never
"issue 1 of 13" (Hai, 2026-12-27). Do not count the issues inside the text
either.

## One more issue for a milestone that has its issues

1. The piece is agreed by Hai first, as the milestone was.
2. Write the issue as above. Its number will be higher than the others,
   though it may be built earlier. So say where it goes with "Depends on
   #N." for the issue before it, and add "Depends on" the new number to
   the issue after it, if that one has not been started.
3. In one pull request, add the row to the table of the milestone page and
   correct every count and range of numbers there and in
   `docs/milestones.md`.

## Check an issue that is already up

Run `check-issue.sh --issue <N>`, then read the issue against the rules
above. Report what you found, with the line and the rule. An issue may be
corrected while it is open and has no pull request and the factory is not
running on it: `gh issue edit <N> --body-file <file>`. A correction keeps
what the issue asks for; it only makes the lines checkable. A change of
what is asked is Hai's to agree.

## After the issues are up

Changing an issue is fine until the factory has started on it. After that,
the text stays as it is; a change of mind becomes a new issue. The issues
are run with the skill `run-factory`.
