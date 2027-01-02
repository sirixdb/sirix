---
kind: row
---
| A move and a rename of JSON nodes carried the path statistics along after a repair; the same edits of XML nodes did not. The removal of a comment took a value out of statistics that its insertion had never entered. | A repair of one document kind is not finished before the other one has been tested for the same fault. What an insertion counts and what a removal takes off has to be decided in one place. | [XML path statistics](postmortems/2027-01-xml-path-statistics.md), `XmlPathStatisticsTest` |
