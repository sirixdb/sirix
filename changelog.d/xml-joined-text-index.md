---
section: Fixed
---
- **A CAS index no longer finds a text that was joined away.** When the node between two XML texts was
  removed, the texts became one, but the value of the second one stayed in the CAS index and in the path
  statistics. An index that was built before keeps such entries until it is created again
  ([JAPI-316](spec/JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes),
  [write-up](docs/postmortems/xml-joined-text-index.md)).
