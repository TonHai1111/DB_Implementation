---
name: report-status
description: Say in a few lines where the work on this project stands - which issues of the milestone in progress are merged, open or stopped, which pull requests wait for Hai, the state of CI on main, what is running now and what comes next. Use it for a check-in, for "where are we", "what is the status", "what waits for me", or at the start of a session.
---

# Report where the work stands

Hai often has a few minutes, and listens to the report or reads it on a
phone. The report must be short enough to be read aloud, and it must begin
with what needs Hai.

## Gather the facts

```
.claude/skills/report-status/scripts/status.sh
```

The path is from the root of the repository. The script takes about twenty
seconds and changes nothing. It prints:

- the GitHub milestones that have open issues, with their open issues and
  whether each is for the factory;
- the milestones that are finished;
- the open pull requests: a draft or ready, from the factory or not, the
  issue it closes, the state of CI, and what it touches, which decides who
  merges it;
- the state of CI on `main`;
- whether the factory is running on this machine, and on what;
- the last five merges.

The words for the state of CI are those of the skill `read-ci`. "Not
finished" may mean running, or waiting for a machine.

For what is done and what is open, GitHub is right: an issue that is closed
is merged. For the order in which the milestones are built and what each
is for, read `docs/milestones.md`. That page may be a step behind on what
is done; do not report its words for the state.

**The milestone in progress** is the one whose issues are being built now.
When two have open issues, as when a short step runs beside a milestone,
name the one the factory is working on first and give the other one
sentence.

The script cannot see what this session is doing besides the factory: an
agent that is working, a pull request that is about to be opened, a
question that was asked and not answered. Add those from what you know.

## What waits for Hai

Go through the open pull requests and sort them. A pull request waits for
Hai when:

- it touches `.github/` or `.sandcastle/`: only a person merges those;
- it is not from the factory and is not a skill: plans, results and other
  documents are merged at Hai's word;
- it is from the factory and is a draft, or left open, with a finding that
  is a decision by the rule of the skill `sort-findings`.

A pull request does not wait for Hai when the factory will merge it by
itself, when it only adds a skill under `.claude/skills/` (Claude merges it
once CI passed and a fresh agent used the skill), or when only cancelled
CI jobs are in the way; those are started again without asking. The script
says which of these a pull request is, in its last line for it.

An open issue that is not for the factory is written by Claude. It waits
for Hai only once it has a pull request that does; until then it belongs
under "Next".

A pull request that waits for Hai while its CI is not finished still
waits for Hai: say both.

Say for each waiting pull request what is asked, in a few words, and
whether its CI passed. "Pull request 74 waits for your word to merge; its
CI passed" is enough.

## The form of the report

Five parts, in this order. Leave a part out when it has nothing to say.

1. **Waiting for you**: each pull request or question, and what is asked.
   If nothing waits, say "Nothing waits for you" first.
2. **The milestone in progress**: its name, how many issues are merged of
   how many, and which issue is being built now.
3. **Stopped**: anything that will not go on by itself and is not already
   under "Waiting for you", such as a real CI failure that is being looked
   at, with its reason in one line.
4. **CI on `main`**: one line. "Passed", or what is not.
5. **Next**: what happens next without Hai doing anything.

Rules for the words:

- Issues and pull requests by their GitHub numbers only: "issue 65", "pull
  request 74". Never "the third issue" or "issue 3 of 9".
- No tables and no lists inside lists; they cannot be read aloud. One short
  sentence for each point.
- Whole numbers and plain words. Leave out commit numbers, run numbers and
  branch names unless Hai asked for them.
- Say what is not known. "CI on main is not finished" is a fact; do not
  turn it into "CI is fine".
- Ten sentences at most for a check-in, not counting the names of the
  parts. A longer report is for when Hai asks for the detail.
- The times GitHub gives are in UTC. Say "an hour ago" or give the local
  time, not GitHub's date.
- End with the one question that most needs an answer, if there is one.
