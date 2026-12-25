---
kind: row
---
| A reader took the number of references of a parent page as a signed byte, so a damaged number became an empty page. Every later field had a strict test, the number did not. | Read a count unsigned and compare it with its limit before anything else. A test of strict reading changes every field of an image, the counts and lengths in front of the payload included, and asks that each accepted image is the one the writer emits. | [Parent page slots](postmortems/lenient-parent-page-slots.md), `ParentPageSlotsStrictTest` |
