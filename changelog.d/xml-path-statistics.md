---
section: Fixed
---
- **The path statistics of an XML resource follow its edits.** A move or a rename left the values of the
  nodes in the statistics of their former path, and a comment or processing instruction was taken out of
  the statistics, or entered by a change of its value, although it is not counted when it is inserted. No
  query reads these numbers for XML yet
  ([JAPI-321](spec/JAPI-java-api.md#japi-321--the-statistics-of-an-xml-path-are-about-the-values-it-has),
  [write-up](docs/postmortems/2027-01-xml-path-statistics.md)).
