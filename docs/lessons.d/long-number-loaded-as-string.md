---
kind: row
---
| A lenient JSON reader returned a number of 66 digits, `NaN` and `01` as strings, and a load stored them. | Read input that is stored with a strict parser; test numbers around the parser's own limits. | [A long number loaded as a string](postmortems/long-number-loaded-as-string.md), `JsonInputExactnessTest` |
