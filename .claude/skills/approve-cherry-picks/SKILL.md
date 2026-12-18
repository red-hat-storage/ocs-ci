---
name: approve-cherry-picks
description: Find the open cherry-pick PRs created by the Prow bot for an original PR and post /lgtm and /approve (optionally the verified label) on them.
when_to_use: When user asks to approve, lgtm or merge the cherry-picks / backport PRs of a PR
disable-model-invocation: true
---

# Approve cherry-pick PRs created by the Prow cherrypicker bot

After `/cherry-pick-comment` the bot (`openshift-cherrypick-robot`) opens one
PR per release branch. Tide merges each of them automatically once they have
`approved`, `lgtm` and `verified` (see docs/code_review.md). This skill finds
those PRs and adds the labels in bulk.

Usage: `/approve-cherry-picks [original PR number or URL]`

## Instructions

1. **Identify the original PR**: use the argument. If missing, ask the user.
   Repo is `red-hat-storage/ocs-ci` unless the URL says otherwise.

2. **Find the open cherry-pick PRs**:
   ```bash
   gh pr list --repo red-hat-storage/ocs-ci --state open \
     --search '"automated cherry-pick of #<PR>" in:body' \
     --json number,title,baseRefName,author,labels,url,statusCheckRollup
   ```
   Only keep PRs whose author is `openshift-cherrypick-robot`. Sort by base
   branch with `sort -V` semantics (4.14 ... 4.22, 5.0).

3. **Sanity check each PR before approving**:
   - The diff should match the original PR (same files). Compare with
     `gh pr diff <n> --name-only` against the original's file list. If a PR
     differs (conflict resolved by hand, extra files), flag it and exclude
     it by default.
   - Note which already have `lgtm`, `approved`, `verified`, or a
     `do-not-merge/*` label, so only missing actions are done.

4. **Show a table** (PR, base branch, labels, diff matches?) and ask with
   AskUserQuestion which actions to do (multi select):
   - **GitHub approving review** (first option, recommended): a real review
     via `gh pr review <n> --approve`. Prow converts it into the `lgtm` label.
   - `/lgtm` and `/approve` comments (alternative). Needed for the `approved`
     label if it does not appear after the review.
   - add the `verified` label directly (only when the change is identical to
     the original PR and the original was verified or the change is trivial;
     `/verified` is limited to collaborators, so use
     `gh pr edit <n> --add-label verified`)
   Also ask whether to include all listed PRs or only some.
   Remind the user that **after all conditions are met Tide merges the PRs
   automatically.**

5. **Apply for each selected PR** (skip actions already done):
   ```bash
   # Option 1: real approving review
   gh pr review <n> --repo red-hat-storage/ocs-ci --approve
   # Option 2: comments
   gh pr comment <n> --repo red-hat-storage/ocs-ci --body "/lgtm"
   gh pr comment <n> --repo red-hat-storage/ocs-ci --body "/approve"
   gh pr edit <n> --repo red-hat-storage/ocs-ci --add-label verified
   ```
   Each comment contains only the command. After a review, wait ~20s and
   check the labels (`gh pr view <n> --json labels`); if `approved` is still
   missing, post `/approve` (ask first if the user chose review only). `/approve` requires the user to be
   in the OWNERS approvers. If Prow replies that the user is not allowed,
   report it and stop.

6. **Report**: PRs processed, actions done, anything skipped and why. Do not
   wait or poll for merges.

## Notes

- Never act before the user confirmed the list and the actions.
- Never touch PRs not authored by the cherrypicker bot.
- The `verified` label is removed automatically on every push to a PR
  (`.github/workflows/remove-verified-label.yml`), so add it last.
