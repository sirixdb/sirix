---
section: Fixed
---
- **A CAS index finds a moved XML text at its new place only.** When a text was moved next to another text
  and joined it, the CAS index kept a second entry with the joined value under the path the text had come
  from. A search below that path returned the text, and a search over all paths returned it twice. An index
  that was built before keeps such entries until it is created again
  ([JAPI-316](spec/JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes),
  [write-up](docs/postmortems/2027-01-xml-moved-text-index.md)).
