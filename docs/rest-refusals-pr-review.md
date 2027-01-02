# REST refusals before the 1.0 freeze

Review corrections: resource GET queries and matching HEAD requests now refuse every numeric or
timestamp range selector with 400 on JSON and XML. Logout accepts the object returned by `/token`
directly, using `access_token` and optional `refresh_token`; wrappers and hyphenated aliases no
longer select tokens. OpenAPI and its executable conformance scenarios use this single shape.

Vision check: exact refusals prevent silently reading the wrong history and keep temporal reads
explicit. The range check performs four parameter lookups per query request, with no per-record
work. No timing evidence is claimed by this review phase.

Owner merge decisions retained: compiled plans remain available on windowed queries. The single
diff route retains `first-revision-timestamp` and mixed numeric/timestamp revision pairs, including
on the flat representation. These finished-branch behaviors require the owner's attention at merge
approval. This review does not change those retained behaviors or execute delivery phases.

Verification in this review is limited to the affected REST regression and conformance tests.
Fail-before evidence refresh, mutation testing, work budgets and delivery checks belong to the
outer executor's validation phases; existing historical manifests are not relabeled as fresh proof.
