---
kind: note
---
# Couple stable artifact names with retry replacement

A retried producer must replace its own evidence without deleting untouched siblings. Verify
uniqueness across the effective matrix and exercise replacement with existing artifacts; checking
only the first upload misses immutable-name conflicts during recovery.
