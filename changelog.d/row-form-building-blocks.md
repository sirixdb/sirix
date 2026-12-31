---
section: Added
---
- **Shape table.** A resource can hold a table of shapes, which the row form of document pages will name by number: page kind 23, named by slot 14 of the revision root, append-only, at most 65,536 shapes. (FMT-266, FMT-267).
- **Times as numbers.** A conversion of the five common forms of a date or time to a number and back, for the row form (FMT-263).
- **Row form of document pages.** An encoder, a decoder and the checks of the row form (page kind 22), and the choice between it and the slotted form (FMT-260 to FMT-265, FMT-268, FMT-273).
- **Row pages can be read.** A page in the row form is read in place, also beside pages of the slotted form in one tree and in one chain of fragments (FMT-272).
- **A page of rows takes only its own shapes.** Opening the first page after a start loads the shapes that it names and no longer all with a lower number, which cost a cold query up to 0.35 MB (FMT-267).
