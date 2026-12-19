---
section: Fixed
---
- **XML resources can be read without naming `application/xml`.** `GET /{database}/{resource}` on an XML resource answered 500 for `Accept: */*`, for no `Accept` header and for every other header without `application/xml`, so the web GUI's explorer could not open it. A resource is now read in the format it stores unless `Accept` names only the other one; a JSON resource likewise answers an `Accept` that lists `application/xml` beside a wildcard.

- **`maxLevel` no longer drops XML content above the limit.** On an XML resource every branch that ended in a text, comment or processing instruction, or in an element closed by the limit, made the read cut all later branches too early.
