---
section: Added
---
- The nightly benchmark set now tracks read and write speed of the indexes and the document: HOT point
  lookups, hot-key lookups and lower-bound seeks, the HOT writer's append-and-commit shot, inserting a
  number, a string and an object record with commit, a Chicago import, and a new document-read
  benchmark (`JsonDocumentReadBenchmark`: `moveTo` by node key, first-child / right-sibling
  navigation and a full descendant scan, one cursor move per operation). The new series have no
  history and are judged once they have the recorded nights the trend rule needs. The rules an entry
  of the set must meet are CONV-305.
