---
section: Fixed
---
- A JSON `jn:open-revisions` query on a standard collection now borrows its resource session once. Two timestamps in the same revision open a single reader, and a failed range releases readers already opened by that range. A revision committed after its top-level object or array was removed now contributes no item instead of failing the whole range as if the resource had been created later. The range is one collection operation, so a REST query behind the authorization decorator resolves it exactly as an embedded one does and releases every reader it opened when a revision in the range cannot be read. An end instant before the start instant is now rejected with a diagnosable error instead of borrowing a session and failing on a negative array size.
