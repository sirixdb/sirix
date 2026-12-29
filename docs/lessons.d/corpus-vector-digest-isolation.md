---
kind: note
---
# Settle reader identity before comparing answer modes

Closing a store or clearing global caches does not release database identity claims. Reopening a
deterministic history at another path can therefore legitimately re-key its settings. Establish the
store identity with the normal reader before taking a snapshot that compares two reader modes;
retain the exact file-difference assertion so unrelated mutations still fail the test.
