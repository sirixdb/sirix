---
kind: row
---
| A waiting call asked "finished?" and then "running?"; the part finished between the two, and "not running" was taken for "its thread has died". | Two looks at a state that another thread changes do not add up to one. Ask for the one state that matters, in one call, and read what decides last. A model that makes two steps one cannot find a fault between them. | [Write-up](postmortems/finished-part-taken-for-a-dead-thread.md), `BackgroundCommitTest` |
