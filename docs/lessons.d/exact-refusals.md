---
kind: row
---
| Conflicting selectors, unreadable bodies and foreign formats were each passed over at one place and answered as another resource, a server fault or an unknown path; the schema suite had recorded the 500 as documented. | Refuse an input that is not used, name the client's fault at the place that reads the body, and treat a documented 500 for a client's fault as a bug. Read parameters of one kind in one place, not once per handler. Send every malformed input to every route that reads it and compare the state before and after. | [REST refusals](postmortems/2026-12-rest-refusals.md), `RefusalStatusHttpTest`, `SwitchParameterHttpTest`, `AbsentNodeSerializationTest` |
