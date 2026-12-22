---
section: Fixed
---
- **Internal sequential rollback reaches every participant.** A participant whose rollback fails no
  longer strands the writers after it or leaves the aborted transaction registered, where closing
  the manager would commit it. Each failure is reported with its participant index
  ([JAPI-108](spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope)).
