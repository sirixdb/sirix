---
section: Changed
---
- **Node keys are allocated once, also after a revert.** The specification now states what the
  engine does ([VER-104](spec/VER-versioning-bitemporal.md#ver-104--node-keys-are-allocated-once)):
  a revert keeps the node-key frontier of the last committed revision, so a node inserted after a
  revert never takes the key of a node that existed between the revert's target and the revert.
  TXN-311 and TXN-403 said the opposite and are corrected. No engine behaviour and no stored byte
  changes; two test classes pin the rule for JSON and XML and every versioning strategy.
