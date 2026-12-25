---
section: Added
---
- **The diff tree takes a scope, a child range, a change budget and a run threshold.** With
  `format=tree`, `startNodeKey` and `startSide` select a subtree, also a deleted one;
  `firstChildKey` and `lastChildKey` with their sides select an inclusive range of its children;
  `changeBudget` and `runMin` bound the answer. Changes that do not fit are grouped and counted,
  never dropped (REST-313).
