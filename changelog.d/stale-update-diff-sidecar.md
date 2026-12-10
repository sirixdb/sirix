---
section: Fixed
---
- **A truncated resource no longer serves the destroyed timeline's update diff (FMT-218).** An
  update-diff sidecar — the per-commit `update-operations/diffFromRev<old>toRev<new>.json` cache —
  was identified by its resource name and the two revision numbers alone. `truncateTo` left those
  files in place, and because it reissues the revision numbers above its frontier, a reissued
  revision whose commit publishes no sidecar of its own (any revision published during a bulk
  insertion, as an auto-committing subtree insert produces) was served the removed history's
  operations as its diff.
  Every newly published sidecar now carries an `incarnation-id` member, the resource's live
  FMT-209 incarnation id. A reader refuses a sidecar whose id is absent, malformed or another
  incarnation's and serves the computed diff instead, so a refusal is a cache miss and never a
  failed request.
  `truncateTo` drops the sidecars above its frontier, and a backup restore drops the ones it copied.
  Both rules cover REST's enriched cache too; retained pairs are atomically restamped to the new
  incarnation, while foreign files remain refused. Directory iteration failures are best-effort.
  Incarnation metadata is stripped at both REST response boundaries.
  The diff documents served by the REST `/diff` route and `jn:diff` are unchanged.
