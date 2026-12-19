---
section: Fixed
---
- **Internal sequential commit reports failures.** A participant failure now raises an exception
  carrying its index, original cause and compensation outcome. Independent cleanup continues and
  manager shutdown attempts each pending transaction once
  ([JAPI-108](spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope)).
