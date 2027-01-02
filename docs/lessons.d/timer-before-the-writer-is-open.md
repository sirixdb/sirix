---
kind: note
---
## An object must not start a thread on itself while it is made

A constructor that starts a timer hands out an object whose subclass has not set its fields and whom nobody has registered. Give the start a method of its own, and let the owner call it last. A test makes the opening slower than the timer instead of the timer faster than the opening. Evidence: [post-mortem](postmortems/2026-12-timer-before-the-writer-is-open.md).
