---
section: Fixed
---
- **`POST` of a JSON update takes exactly one JSON document.** A body that is not JSON, such as `foobar` without quotes, answers
  400 and changes nothing, as `PUT` does; the bare word was stored as a string. Of `44 x` or `"a" "b"` the first value was stored and
  the rest dropped; both are refused now. An update without a body answers 400 instead of 500 (TXN-921).
