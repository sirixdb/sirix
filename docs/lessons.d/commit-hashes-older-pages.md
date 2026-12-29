---
kind: row
---
| A checksum in every page reference was priced by reads only, and the audit said that a commit does no more hashing. A commit reads the older fragments of index leaves from the file: it hashed about 300 pages, and one record took 21 % more instructions. The hash library made it worse, because it reads a memory segment through a virtual call for each 8 bytes. | Count commits as well as reads for every change of how a page is read. Compare the same build with the new step switched off before naming a cause. | [M1 in the audit](FORMAT_FREEZE_AUDIT.md), `SegmentXxh3`, `SegmentXxh3PropertyTest`, `hot-leaf-timing.sh` |
