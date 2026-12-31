---
kind: note
---
## A state that only the next call may leave has to be held by the code

If a call leaves an object in a state where only one or two calls are allowed, mark the state in the object before the call gives back its lock. "The caller has to roll back" is no protection when the object has a timer of its own. Test such a call on an object with every background activity it can have. Evidence: [post-mortem](postmortems/2026-12-timed-commit-after-truncate.md).
