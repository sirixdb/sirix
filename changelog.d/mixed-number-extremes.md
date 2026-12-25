---
section: Fixed
---
- **`min` and `max` over a field of mixed number types return the stored number.** The result had the
  widest type in the field, so that an integer above 2^53 beside a double lost digits
  ([QRY-903](spec/QRY-query-execution.md#qry-903--both-routes-give-the-same-answer),
  [write-up](docs/postmortems/2026-12-mixed-number-extremes.md)).
