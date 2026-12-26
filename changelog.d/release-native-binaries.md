---
section: Added
---
- **Releases attach native Linux x64 binaries** of `sirix-cli` and `sirix-rest-api`, compiled with a
  profile collected for that release. Before anything is published, every artifact - binaries,
  container image and jars - is downloaded from where it is staged and must pass a
  [store, query, diff, revert and restart round trip](docs/VERIFICATION.md#release-artifacts-checklist).
