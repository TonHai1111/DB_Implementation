---
name: sort-findings
description: Sort what the mini factory's reviewer left open on a pull request of this project - a small finding goes back to the factory as a comment without asking, a decision goes to Hai. Use it when a factory pull request is a draft, when the review of the final change asked for changes, when the factory says it will not merge, or when asked what is open on a pull request.
---

# Sort the reviewer's findings

The factory has a second agent review every change against the "Done when"
list of its issue. When the reviewer still has findings after its last
review, the pull request is opened as a draft, or left open, and the
factory does not merge it. Somebody must decide what happens with each
finding. This skill holds the rule for that. Hai set it on 2026-12-27: a
small finding goes back to the factory at once; only a real decision waits
for Hai.

## Read what is open

```
.claude/skills/sort-findings/scripts/findings.sh 59
.claude/skills/sort-findings/scripts/findings.sh --all 59
```

The path is from the root of the repository. The script changes nothing.
It prints the verdict of the newest review, the lines of "Done when" that
the reviewer did not tick, the open findings, the last reason the factory
gave for not merging, and the comments on the pull request that are not
the factory's. `--all` prints every review in order, to see whether a
finding came back. The first line says whether the pull request is open,
merged or closed, and adds "a draft" when it is one.

- A verdict of approve may carry a note for the reader. A note is not a
  finding. When asked what is open, give it as a note and say so.
- A reason that is about CI, such as "CI is not fully green: check-macos
  (cancel)", is not a finding either. Cancelled jobs are started again by
  `watch-pr.sh` of the skill `run-factory`; a job that really failed is
  read with the skill `read-ci`.

For the full text of a finding, with the reviewer's suggested fix, read the
pull request itself: `gh pr view 59 --comments`. The first review is in the
description; a review of the final change is a comment.

## The rule

Sort each finding by itself, and give the reason in one line.

**Small: it goes back to the factory, without asking.** Both must hold:

- The reviewer finds the code otherwise right. Its verdict says what works,
  and the finding is about one thing that is missing or off.
- The fix is local: a test that cannot fail, a test that is missing, the
  words of a message, an edge case, a line of a document that does not
  match the code. It does not change what the issue asked for.

**A decision: it goes to Hai.** Any one is enough:

- The finding questions the design, or the wording of the issue: the issue
  asks for something that cannot be built as written, or two of its lines
  disagree, or the reviewer could not check a line of "Done when" at all.
- Fixing it means a change to `.github/` or `.sandcastle/`.
- **The finding comes back.** It was sent back once already, and the review
  after the fix still has it, or a finding about the same thing. Do not
  send it a second time. "Sent back" means a comment was posted for it; the
  script lists those comments. A note in an earlier verdict of approve does
  not count.
- It is not clear which of the two it is. Then it is a decision.

When one pull request has small findings and a decision, send nothing back
yet. Report all of it to Hai, sorted.

## Send a small finding back

The comment is posted under Hai's name on a public repository. So it holds
the reviewer's finding and its suggested fix, and nothing else: no opinion
of your own, no new request, no word about anything else in the change.

1. Write the comment in this form:

   ```
   Please fix the reviewer's open finding before this is merged.

   `<file>:<line>`: <the finding, in the reviewer's words, shortened only
   where it repeats itself>.

   <The fix the reviewer suggested. If it suggested none, the smallest fix
   that answers the finding, for example "Add a unit test for ...".>

   Change nothing else.
   ```

   Several small findings go into one comment, one paragraph each. A
   finding that names several places stays one paragraph, under the first
   place. Keep code names as the reviewer wrote them. Write the file
   outside the repository, in a temporary folder.

2. Post it: `gh pr comment <N> --body-file <file>`. Never put the factory's
   own mark `<!-- mini-factory -->` into the comment; the factory would
   take the comment for its own and not answer it.
3. If the pull request is a draft: `gh pr ready <N>`. The factory does not
   merge a draft, and it leaves a draft a draft after its fix.
4. Hand it back to the factory:
   `.claude/skills/run-factory/scripts/watch-pr.sh <N>`, in the background.
   The factory hands the comment to its agent, runs the checks, waits for
   CI and reviews the final change again before it merges.
5. Read the last line that `watch-pr.sh` prints; it begins with `RESULT:`
   and the page of `run-factory` says what each ending means. If the pull
   request is not merged, run `findings.sh --all <N>` again. If the finding
   is still there, it came back: that is now a decision for Hai.

## Report a decision

Tell Hai, short: the pull request and the issue by their GitHub numbers;
the finding in one or two sentences; why it is a decision; and what the
choices are, with the one you would take first. Then wait. Do not merge,
close or change the pull request.

## What this skill does not do

It does not fix findings by hand in the factory's branch, does not merge,
and does not judge whether the reviewer is right. A finding that looks
wrong is a decision for Hai, not a reason to pass over it.
