---
kind: note
---
## A close must not make the object ready again

A close that is built from "undo and go on" hands fresh state to an object that ends, and another thread can still reach it. Split the undoing from the going on, and let the close do only the first. A test of a call beside a close has to go on after its first refusal; otherwise it never reaches the later steps of the close. Evidence: [post-mortem](postmortems/2026-12-close-moves-the-cursor.md).
