---
name: cherry-pick-comment
description: Post one Prow "/cherry-pick release-X.Y" comment per selected release branch on a PR. Discovers active release branches dynamically.
when_to_use: When user asks to cherry-pick a PR to release branches, backport a PR, or add /cherry-pick comments
disable-model-invocation: true
---

# Cherry-pick PR to release branches via Prow comments

Prow's cherrypicker plugin creates the backport PR when it sees a comment
`/cherry-pick <branch>` on a PR (it acts once the PR is merged, or right away
if it is already merged). One comment is needed per target branch. Only
org members can use the command.

Usage: `/cherry-pick-comment [PR number or URL]`

## Configuration

- **Minimum active release**: `4.14` (oldest release branch still receiving
  backports). Branches older than this are never offered. When support for an
  old release ends, bump this value here.
- Newer branches (4.22, 5.0, 5.1, ...) are picked up automatically from the
  remote, nothing to change when a new release branch appears.

## Instructions

1. **Identify the PR**
   - Use the argument if given (number or URL). Otherwise use the PR of the
     current branch: `gh pr view --json number,baseRefName,state,title,url`
   - If neither works, ask the user for the PR number.
   - Repo is `red-hat-storage/ocs-ci` unless the URL says otherwise.

2. **Read the PR**
   ```bash
   gh pr view <PR> --repo red-hat-storage/ocs-ci --json number,title,state,baseRefName,url,comments
   ```
   Show the user the title, state and base branch.

3. **Discover release branches** (always from the remote, never hardcode):
   ```bash
   git ls-remote --heads https://github.com/red-hat-storage/ocs-ci.git 'release-*' \
     | sed 's#.*refs/heads/##' | grep -E '^release-[0-9]+\.[0-9]+$' | sort -V
   ```
   Keep only versions >= the minimum active release above. Drop the PR's own
   base branch (a PR on `release-4.20` cannot be cherry-picked to itself).

4. **Skip branches already requested**: look through the PR comments for
   existing `/cherry-pick release-X.Y` lines and exclude those branches. Tell
   the user which ones were skipped.

5. **Ask which branches** with AskUserQuestion (the user confirms the list
   before anything is posted). Offer:
   - "All active branches" (list the exact branches in the description)
   - "Latest 3 releases"
   - "Pick specific branches" (user answers through Other, e.g. `4.20, 4.21, 5.0`)
   If the PR base is not `master`, mention that it is a PR to a release branch.

6. **Post one comment per branch**, oldest to newest or in the order given:
   ```bash
   gh pr comment <PR> --repo red-hat-storage/ocs-ci --body "/cherry-pick release-4.20"
   ```
   The body must be only the command, a single line, nothing else, so Prow
   parses it. Do not combine several branches in one comment.

7. **Report**: list the branches commented. Remind the user that the
   cherrypicker bot will open the backport PRs after the PR is merged, and
   those PRs need their own `lgtm`, `approved` and `verified` labels before
   Tide merges them. Do not wait or poll.

## Notes

- Never post comments before the user confirmed the branch list.
- If `gh` fails with a permission error, report it, don't retry in a loop.
- Cherry-pick conflicts are reported by the bot on the PR. They must be
  resolved manually with `git cherry-pick`, this skill does not do that.
