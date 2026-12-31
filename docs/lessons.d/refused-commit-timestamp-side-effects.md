---
kind: row
---
| An updating query was refused for its commit timestamp after its changes were staged, and the close of the store published them. | Validate what a commit needs before evaluation can commit store-function side effects, and test a refusal by what the store holds after it was closed. | [Refused commit timestamp](postmortems/refused-commit-timestamp-side-effects.md), `QueryCommitTimestampTest`, `QueryTimestampAdmissionTest` |
