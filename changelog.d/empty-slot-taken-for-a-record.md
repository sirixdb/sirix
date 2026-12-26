---
section: Fixed
---
- **A revision with Dewey IDs stays readable when a record leaves its page.** Reading it could fail with an
  `IndexOutOfBoundsException` after values had grown, under every versioning type except `FULL`.
