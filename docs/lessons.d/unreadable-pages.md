---
kind: row
---
| Reads caught the I/O error of a page and answered "no record"; a caller that waited for the record looped. | "Cannot tell" and "is not there" are two answers. A read path never turns an I/O error into an absent value; only an advisory read-ahead may ignore one. | [A page that could not be read](postmortems/unreadable-page-as-absent-record.md), `UnreadablePageConformanceTest` |
