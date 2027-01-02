# SirixDB specification

Specification target: **SirixDB 1.0.0**. The P0 chapters below are drafts for adoption
before the approximately **9 December 2026** format/API freeze. They define intended
behavior, with implementation/test gaps and open decisions recorded explicitly.
The NATIVE design retains its existing adoption status, and the VTP chapter was
approved on 23 December 2026 with its interface stable from 1.0. No new runtime
conformance or frozen release artifact is claimed by this documentation change.

| Chapter | Contract | Status |
|---|---|---|
| [CONV](CONV-conventions.md) | normative language, IDs, evidence, how documents cite code and link each other, the documented optimizer pipeline, the traceability tool with its waivers and rollout, which CI jobs a pull request runs and how their results are told apart, official work budgets, timed acceptance verdict, results ledger, nightly trend tier and the measurement of every exact-zero allocation budget | P0 draft |
| [FMT](FMT-disk-format.md) / [corpus inventory](FMT-corpus-inventory.md) | persisted bytes, feature negotiation, strict readers, compatibility | P0 draft |
| [TXN](TXN-transactions-durability.md) | isolation, durability, recovery, async commits, hooks and backup consistency | P0 draft |
| [VER](VER-versioning-bitemporal.md) | revisions, timestamps, retention representation, versioning equivalence; what a vector index finds, its recall and its work | P0 core draft |
| [CONF](CONF-configuration.md) | persisted database/resource settings and format-affecting defaults | P0 persisted-settings draft |
| [JAPI](JAPI-java-api.md) / [manifest](JAPI-stable-api-manifest.md) (generated) / [tiers](JAPI-api-tiers.txt) | Java ownership/errors/hooks/identity and explicit compatibility inventory | P0 draft; three-tier boundary decided |
| [REST](REST-api.md) | OpenAPI baseline, revisions, preconditions, authorization, errors; the diff-annotated resource read: change entries, aggregated tree, counts and sizes, budget and scope, change sources, work budgets, concurrency; revision-pinned query result paging: result window, snapshot token, pinned revisions; typed path summaries: selection, segments, refusals, read work | P0 draft |
| [MEM](MEM-memory-pool.md) | one evictable memory pool: frames return budget across size classes, one cache frame budget with proportional eviction, compact-image pool reservation | P0 draft (decisions of 2026-11-26 folded in); steps 1, 2 and 3 implemented (`partial`) |
| [QRY](QRY-query-execution.md) | column-served predicated count/sum with nested array membership: claimed shapes, interpreter equality, scope and seam proofs, threads, revisions, work/allocation budgets; readers of stored descendant counts; one resolver for every revision a query does not name; what a failed query releases in a session that outlives it; who owns every reader a query opens; the update script of `xn:diff` and the session a diff borrows; XML temporal functions | P0 draft (maintainer decisions of 2026-11-28 folded in) |
| [VTP](VTP-valid-time-split.md) | change or delete a JSON or XML record for a part of its valid time: split table, identity of the pieces, response mapping, exact copies, one revision, errors | Approved 2026-12-23, interface stable from 1.0; interval planner, range type, strict bounds and error codes implemented (`partial`), no surface performs a split yet |
| [OPS](OPS-operations.md) | what a release publishes: supported platforms, native archives, profile-guided builds, the smoke test of every published artifact, the release block and its rehearsal | Draft; distribution scope only |
| [NATIVE](NATIVE-embedded-c-api.md) | JVM-free C/C++/Rust/Python embedding, stable ABI 1, JSON/XML parity; the Linux x64 build artifact (NATIVE-502 to NATIVE-507); no build-host path in a shipped native executable | Design adopted for 1.0; build artifact implemented as an ABI 0 preview and NATIVE-508 implemented for `sirix-cli` and `sirix-rest-api` (`partial`); runtime implementation pending |

Requirement IDs are stable and never reused. Every numbered requirement has a test
mapping or an explicitly planned conformance case. Source-backed mappings are not test
pass claims. The trace tables are maintained by hand; [`spec_trace.py`](tools/spec_trace.py)
checks them against the requirements and reports which MUSTs no test cites. Follow
[CONTRIBUTING](../CONTRIBUTING.md) and [VERIFICATION](../docs/VERIFICATION.md) for validation.
See [changes](CHANGELOG.md) and [retired IDs](RETIRED.md).

The [durability workflow](../.github/workflows/durability.yml) runs the three core crash
harnesses annotated with `@Verifies`. The `Specification traceability` job reports unmapped
MUSTs, dangling references and requirements that only an opt-in lane verifies; it is report-only
until [CONV-405](CONV-conventions.md#conv-405--report-only-rollout-and-the-switch-to-blocking)'s
conditions hold. Repository-wide annotation migration, response validation beyond the operations
the REST suites reach ([REST-101](REST-api.md#rest-101--one-rest-schema-baseline)) and compiled
API checking remain planned.
Full MODEL/IDX/DIFF/LIM/SEC chapters, query execution beyond the [QRY scope](QRY-query-execution.md#scope),
and broader valid-time semantics remain P1;
MCP, OPS beyond distribution, and formal models remain later work. Required cross-cutting decisions already
have stable owners here: HOT rules FMT-301–304, defaults CONF-106, budgets CONV-301,
JSON replacement JAPI-301–302, exact XML copies JAPI-303, one XML root element JAPI-304, the content of XML documents JAPI-318, JAPI-319 and REST-227, the insert positions of a REST update REST-229, one interpretation of a document type definition JAPI-320, stored DeweyIDs JAPI-305, refused moves JAPI-312, indexes after moves JAPI-313, XML replacements JAPI-314, the place of an XML import JAPI-315, joined XML texts in indexes JAPI-316, the cursor after an XML removal JAPI-317, applicable JSON diffs JAPI-306 and
equal JSON numbers JAPI-307, derived backup TXN-613, conditional writes TXN-311 with
REST-204/205 and JAPI-111, descendant counts FMT-501, CONF-110 and TXN-901–908 with
JAPI-112, REST-214/215 and QRY-701/702, hash-kind removal CONF-111 with JAPI-113 and REST-216,
the diff-annotated read REST-301–311, and revision-pinned query result paging REST-401–404 with
QRY-801, a query's rights at the engine's write boundary REST-226, a failed query request saves nothing REST-230 and says what it had saved before REST-232, no successful change is lost QRY-812/814 and REST-231, an updating query is evaluated once QRY-813, the diff functions QRY-901/902, and XML valid time VER-402/403 with CONF-112, QRY-910 and
REST-225.
