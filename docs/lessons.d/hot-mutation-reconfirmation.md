---
kind: note
---
## Re-confirm mutation reviews after behavior-preserving method edits

A mutation gate can reject an arithmetic-only fix even when every changed-line mutant is detected:
CONV-202 requires existing dispositions of changed methods to be re-reviewed. Run the disposition
checker with the complete report and census, review each affected argument, and update its
`checked_at`; an off-diff census identity records no new mutation result.

Validate lesson fragments with the changelog fragment check as well as the mutation checker;
prose notes require `kind: note` front matter before they can be collected.
