---
section: Added
---
- **Pull-request commits carry a Developer Certificate of Origin sign-off.** Every commit of a pull
  request needs a `Signed-off-by: Name <email>` trailer with its author's email (`git commit -s`),
  certifying the [Developer Certificate of Origin](DCO). The `DCO sign-off` check
  (`.github/workflows/dco.yml`, read-only on `pull_request`) names each commit without one and
  prints how to fix it; merge commits and the maintainer's and bots' own commits are exempt. Rules
  DCO-2 to DCO-8: [Verification](docs/VERIFICATION.md#dco-sign-off-check); for contributors:
  [Sign your work](CONTRIBUTING.md#sign-your-work).
