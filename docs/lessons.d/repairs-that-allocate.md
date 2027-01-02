---
kind: row
---
| Two repairs that only added a check made reads allocate more than on main: the settings file was parsed a second time to look for another format version before its checksum, and the entry of an older fragment grew by the checksum it now holds. Their tests asked for the right answer only; only the counting kits found both. | Count what a repair allocates on each read before it is merged. Look for a second version, or explain a refusal, only after the ordinary way has failed. Before a record grows, look for fields in it that are the same in all its neighbours. | `ResourceSettingsReadAllocationBudgetTest`, `ReferenceBlockWriteAllocationBudgetTest`, [What costs more than on main](FORMAT_INTEGRATION.md#what-costs-more-than-on-main) |
