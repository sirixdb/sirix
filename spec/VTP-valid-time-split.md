# VTP — Splitting a record's valid time

Spec target: **1.0.0**. Chapter status: **Approved on 23 December 2026**. Code baseline:
`0f01d501e` (25 December 2026). [Conventions](CONV-conventions.md) define requirement status,
evidence and conformance. Implemented so far: the Java service, the query functions and the REST route
for JSON and XML records. The VALIDTIME index of XML is missing. A test named under **Planned** does
not exist.

## Scope

A record that is valid from January to July says "Berlin". The person moved to Munich from March to
June. This chapter defines the one operation that records such a fact: change, or delete, a record
**for a part of its validity**, and keep the rest of the validity as it was. SQL calls this
`UPDATE … FOR PORTION OF`.

```text
before   |------------- Berlin -------------|          one record
         Jan      Mar          Jun         Jul
after    | Berlin |   Munich   |  Berlin    |          three records, one new revision
```

In scope: JSON object records in an array, XML elements as records, half-open ranges, explicit
bounds, microsecond precision, strict errors, a restricted patch, query functions, one Java service
and one REST route on top of it.

Out of scope for 1.0: records that are not in an array (JSON) or are the document element (XML);
bounds that are not direct fields of the record; new query syntax; callbacks that compute the new
value; closed intervals; merging of adjacent equal records; uniqueness of validity per business key;
ranges over several resources; stored links between a piece and its original
([Deferred work](#deferred-work)).

Existing temporal reads do not change ([VER-401](VER-versioning-bitemporal.md#ver-401--transaction-time-and-valid-time-are-distinct)).

**Stability:** the query functions, the Java type, the response, the patch rules, the error codes and
the REST route of this chapter are stable from 1.0 (Java: the stable tier of
[JAPI-109](JAPI-java-api.md#japi-109--stable-expert-and-internal-tiers); REST: the compatibility rule of
[REST-102](REST-api.md#rest-102--compatible-rest-evolution)). They cannot change incompatibly before 2.0.

### Terms

| Term | Meaning |
|---|---|
| **record** | the JSON object or XML element that carries the two bounds |
| **portion** | the half-open range `[p,q)` that the caller names |
| **piece** | a record that results from the split: `leading`, `changed` or `trailing` |
| **affected** | a selected record whose validity overlaps the portion |

### What differs between JSON and XML

One interval planner and one batch service serve both. Only this adapter differs:

| | JSON | XML |
|---|---|---|
| Record | object whose parent is an array, at any depth | element whose parent is an element |
| Bounds | direct members, by the configured names | one attribute each (recommended), or one text-only child element each ([CONF-112](CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource)) |
| Place of the pieces | the array slot of the original | the sibling position of the original |
| Finite bound on a piece that had none | replaces a stored null in place; an absent member is appended last | attribute added, or child element appended last |
| Content | members, any nesting | attributes, namespaces, text, comments, processing instructions, child elements |

Attributes are recommended for XML because a name can occur only once on an element, an attribute has
no order and no surrounding white space, and adding one cannot disturb mixed content. The VALIDTIME
index of XML ([VER-403](VER-versioning-bitemporal.md#ver-403--xml-valid-time-index), not implemented
yet) also covers attribute bounds only.

## Requirements

### VTP-101 — Which records can be split

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeRecords.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeRecords.java):`requireRecords`; [JsonValidTimeRecords.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/JsonValidTimeRecords.java); [XmlValidTimeRecords.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/XmlValidTimeRecords.java); [ValidTimeConfig.java](../bundles/sirix-core/src/main/java/io/sirix/access/ValidTimeConfig.java)
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Two selected records of which one contains the other have no defined common result, so the batch is refused; the containing record is the one at fault. A resource whose valid-time path is not a direct field is refused with `VTP0005`, as one without paths. The Java service refuses a node key that does not exist as an illegal argument, which is no split error. The reads of XML take the element children of the document element as records ([VER-402](VER-versioning-bitemporal.md#ver-402--xml-valid-time-records)); the split takes an element at any depth below it.

All records of one call MUST be stored records of one resource. The resource MUST have valid-time
paths, and each path MUST name a direct field of the record. A JSON record MUST be an object in an
array; an XML record MUST be an element whose parent is an element. A call that breaks one of these
rules, or in which one selected record contains another, MUST be refused before any change, even if
the portion would touch no record.

### VTP-102 — The portion

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeRange.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeRange.java); [ValidTimeBounds.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeBounds.java):`parse`
- **Verified by:** [ValidTimeRangeTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeRangeTest.java); [ValidTimeBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeBoundsTest.java); [ValidTimeBoundsProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeBoundsProperty.java); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java) (the text of the portion); [RestValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestValidTimeSplitTest.kt)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The VALIDTIME index stores milliseconds. It can select candidates but never supplies a bound of a piece. The accepted text is the extended format with seconds and `Z` or `±hh:mm`, which the existing reads parse to the same instant; `24:00:00` is the end of its day, and the offset `-00:00` is refused because ISO 8601 excludes it.

The portion MUST be `[p,q)` with `p < q`. The caller MUST state both ends; an end that is explicitly
empty (`()` in a query, `null` in REST, the unbounded factory in Java) is unbounded. Both may be
unbounded. There is no implicit "now".

A finite end MUST be an ISO-8601 instant with an explicit offset, in the years 0001 to 9999 after
conversion to UTC, with no more than six significant fraction digits. Anything else, including a date
without time, a leap second and nanoseconds, MUST be refused and MUST NOT be rounded.

### VTP-103 — Stored bounds are checked strictly

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonValidTimeRecords.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/JsonValidTimeRecords.java):`read`; [XmlValidTimeRecords.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/XmlValidTimeRecords.java):`read`, `requireWritable`; [StoredValidity.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/StoredValidity.java); [ValidTimeBounds.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeBounds.java):`format`; [ValidTimeIntervalIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/interval/ValidTimeIntervalIndexWriter.java):`parseInstant`
- **Verified by:** [StoredValidityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/StoredValidityTest.java); [ValidTimeBoundsTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeBoundsTest.java); [ValidTimeBoundsProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeBoundsProperty.java); [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Reads treat an absent, a null and an unparseable bound as unbounded. The split agrees on the first two, because a null is explicit and a common way to store an open end. It refuses the third: a write that accepted it would turn a typing error into a fact. Reads of XML take an empty bound as unbounded; the split refuses it.

Every selected record MUST have at least one finite bound, and its finite bounds MUST satisfy
VTP-102 and `start < end`. A bound that is absent, or in JSON a stored null, is unbounded. The following
MUST be refused: no finite bound, an unparseable string, a JSON bound that is neither a string nor null,
a bound that occurs twice, and an XML bound element that has child elements or attributes. XML has no
null: an empty attribute or an empty bound element is unparseable and MUST be refused; an open end is
stored by leaving the bound out. These rules apply to every selected record, affected or not. Records
that were not selected MUST NOT be read for this check.

An XML bound element holds one text and nothing else, so one with a comment or a processing instruction
is refused too; a namespace declaration on it is allowed. If the split has to give an XML record a bound
that it does not have, and no prefix for the namespace of that bound is in scope by the rule of VTP-203,
the record is refused with `VTP0003` before the first change, because the bound could not be written
without a new declaration.

An edge that the split introduces MUST be written in UTC as `YYYY-MM-DDThh:mm:ss[.f]Z`, where the
fraction is present only when it is not zero and has no trailing zeros. An edge that the split does
not move MUST keep its stored form: text stays as written, null stays null, absent stays absent. A new
edge of an XML bound that exists changes the attribute's value or the element's text in place. A new
finite edge MUST replace a stored null in place, so that the member keeps its position.

### VTP-104 — The selection is fixed before the first change

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java):`selection`
- **Verified by:** [ValidTimeSplitOracleProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitOracleProperty.java); [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Records with equal content or equal business keys are separate records.

The selected records MUST be complete before the first change. A record named twice MUST be processed
once. A piece created by the call MUST NOT be split again by the same call. The result MUST NOT depend
on the order in which the records are named.

### VTP-201 — The split

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplitPlanner.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitPlanner.java):`plan`
- **Verified by:** [ValidTimeSplitPlannerTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitPlannerTest.java); [ValidTimeSplitOracleProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitOracleProperty.java) (ranges, JSON and XML records); [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The planner is a pure function of four optional instants. It is the only place that compares them. It names the pieces; the batch service creates them.

A record valid in `[a,b)` MUST become exactly the pieces of this table, which is complete. O is the
original content, U the patched content.

| Case | Condition | Update | Delete |
|---|---|---|---|
| portion ends before the record | `q <= a` | unchanged | unchanged |
| portion starts after the record | `b <= p` | unchanged | unchanged |
| portion covers the record | `p <= a` and `b <= q` | `[a,b)` U | nothing |
| portion inside the record | `a < p` and `q < b` | `[a,p)` O, `[p,q)` U, `[q,b)` O | `[a,p)` O, `[q,b)` O |
| portion covers the start | `p <= a < q < b` | `[a,q)` U, `[q,b)` O | `[q,b)` O |
| portion covers the end | `a < p < b <= q` | `[a,p)` O, `[p,b)` U | `[a,p)` O |

An unbounded start is before every instant and an unbounded end after every instant; no machine value
stands in for them. No piece may be empty. Validity MUST NOT be extended, gaps MUST NOT be filled,
adjacent equal pieces MUST NOT be merged, and no other record may change. An overlapping update MUST
split even if the patch leaves the content equal.

### VTP-202 — Boundaries in existing reads

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidAt.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/ValidAt.java); [OpenBitemporal.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/OpenBitemporal.java); [ValidAt.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/ValidAt.java) and [OpenBitemporal.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/OpenBitemporal.java) (`xn:`)
- **Verified by:** [ValidTimeSplitIndexDifferentialProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitIndexDifferentialProperty.java) (the closed and the half-open lookup of the valid-time index); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java); [ValidTimeSplitGuideTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ValidTimeSplitGuideTest.java) (the examples of the guide).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** `valid-at` includes the end of a period, so at the instant of a split it returns both neighbours. The [guide](../docs/VALID_TIME_SPLIT.md) says this and points to `open-bitemporal`. Missing: the lookup of the VALIDTIME index of XML, which does not exist; the `xn:` reads scan the records.

The split MUST NOT change what `valid-at` or `open-bitemporal` mean. At an instant where two pieces of
one record meet, `open-bitemporal` MUST return only the later piece and `valid-at` MUST return both.

### VTP-203 — The patch

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplitPatch.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitPatch.java):`forJson`, `forXml`, `refuseBounds`, `applyTo`; [JsonPatchOperation.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/JsonPatchOperation.java); [JsonPatchValue.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/JsonPatchValue.java); [XmlPatchOperation.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/XmlPatchOperation.java); [XmlNames.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/XmlNames.java)
- **Verified by:** [ValidTimeSplitPatchTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitPatchTest.java) (JSON); [ValidTimeSplitPatchProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitPatchProperty.java) (JSON); [XmlValidTimeSplitPatchTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitPatchTest.java); [XmlValidTimeSplitPatchProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitPatchProperty.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The member names are those of RFC 6902, but this is not JSON Patch: array elements, `move` and `copy` are absent. New operations can be added later.

A patch MUST be a non-empty array of operations `{"op", "path", "value"}`, applied in order to the
changed piece only:

| `op` | Effect |
|---|---|
| `test` | fails unless the value at `path` equals `value` |
| `replace` | sets an existing value |
| `add` | sets the value, creating the last step if absent; its parent must exist |
| `remove` | removes an existing value; takes no `value` member |

- **JSON:** `path` is a JSON Pointer through object members, `value` any JSON value. Equality is
  structural: numbers by value, member order ignored.
- **XML:** `path` is a list of steps separated by `/`, relative to the record: `name` or
  `Q{uri}name` for a child element, `@name` or `@Q{uri}name` for an attribute as the last step. Every
  step must select exactly one node. `value` is a string. Only attributes and text-only elements can be
  tested or set; any single element can be removed. `add` creates an element as the last child.
  A name in a namespace needs a prefix for that namespace in scope, or, for an element, the default
  namespace.

An unknown operation or member, a bad path, the empty path, and a path that names a bound or an
ancestor of one MUST be refused, even when no record is affected. An operation that does not apply to
an affected record, or a failed `test`, MUST fail the whole call.

For JSON this means in detail:

- A patch text that is not one JSON array, or that gives a member name twice in one object, inside a
  `value` too, is malformed. So is a path that is not a JSON Pointer (RFC 6901).
- A path that leads through a bound names it. A bound is never an object, so no such path could apply.
- An operation does not apply if a member that its path names is absent, except the last one of `add`;
  if the stored object has that name more than once; or if a step leads into something that is not an
  object.
- `replace`, and `add` of an existing member, write nothing if the member already has the value with
  the same JSON text. Otherwise they keep the member's place among its siblings. A member that `add`
  creates is the last one.

For XML this means in detail:

- What is malformed for JSON is malformed here, except that a path has no `~` escapes. So are a `value`
  that is not a string or has a character that XML 1.0 cannot hold, a step with a prefix, an attribute
  that is not the last step, and an attribute named `xmlns` or anything in the namespace
  `http://www.w3.org/2000/xmlns/`: a namespace declaration is no attribute.
- Names are compared by namespace URI and local name, never by prefix. A path that leads through a bound
  element names it.
- A text-only element has at most one text as its only child; one without children has the empty string
  as its value. Its attributes do not matter and stay.
- An operation does not apply if a step selects no node, except the last one of `add`; if a step selects
  more than one; or if the element to test or set has any other child than one text.
- `replace`, and `add` of an existing node, write nothing if the node already has the value. Otherwise
  the attribute, or the element and its text, keep their node keys and their place. An element that is
  set to the empty string has no text.
- A new attribute or element gets the prefix of the nearest declaration of its namespace that is in
  scope. An element in no namespace can only be added where no default namespace is in scope. Nothing
  is declared for a new name; without a prefix the operation does not apply.
- Removing an element between two texts joins the second text to the first one, as every element removal
  does.

### VTP-204 — Copies are exact

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`copySubtreeAsLeftSibling`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`copySubtreeAsLeftSibling`
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The XML copy this needs exists: [JAPI-303](JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact) requires and tests that a copied subtree equals its source node by node.

A leading or trailing piece MUST equal the original record in everything except its bounds: names,
values, value types, number text as stored, member and attribute order, expanded names and in-scope
namespaces, every text node including its white space, comments and processing instructions. No text
may be added between pieces. Duplicated `xml:id` values and business keys are the caller's concern
and MUST NOT be changed or refused.

### VTP-301 — Identity after an update

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java):`update`
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [ValidTimeSplitOracleProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitOracleProperty.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** A value replaced by one of another JSON type gets a new node, as in every other update ([JAPI-301](JAPI-java-api.md)). This includes a null bound that becomes a finite one.

The changed piece MUST keep the node key of the original record and of every descendant, except those
that the patch replaces or removes and a null bound member that a new finite edge replaces. The leading and trailing pieces MUST be new records with new node keys
throughout. The pieces MUST stand at the place of the original in the order leading, changed,
trailing.

### VTP-302 — Identity after a delete

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java):`delete`
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [ValidTimeSplitOracleProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitOracleProperty.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Removing an XML element between two texts joins the texts, as every element removal does.

An affected delete MUST end the original record: its node key does not exist in the new revision and
stays readable in the old ones. Every remaining piece MUST be a new record with new node keys, at the
place of the original in the order leading, trailing. If nothing remains, nothing is inserted.

### VTP-304 — History and diff stay what they are

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [BasicJsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/BasicJsonDiff.java); [Diff.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/diff/Diff.java)
- **Verified by:** [ValidTimeSplitDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitDiffTest.java) (JSON); [XmlDiffValidTimeSplitTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/diff/XmlDiffValidTimeSplitTest.java) (XML diff); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java) (XML history)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** [QRY-901](QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second) requires and tests for every edit that the script names only nodes of the old revision and yields the new one. The setting `storeNodeHistory` has no effect on an XML resource, for any write; the history of an XML node is found by looking for its key in each revision.

Node history MUST follow node keys: the history of the changed piece continues the original's, and a
new piece starts in the revision of the split. A diff MUST describe the split as the ordinary inserts,
updates, deletes or replacements it consists of, in the existing format. For XML the update script of
`xn:diff` MUST name only nodes of the old revision.

### VTP-305 — The response maps originals to pieces

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplitResult.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitResult.java):`toJson`
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java); [RestValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestValidTimeSplitTest.kt); [RestXmlValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestXmlValidTimeSplitTest.kt). [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The mapping is returned once and not stored. A caller that needs it later keeps it. Its ranges are canonical UTC text, also for a bound that is stored with another offset. `committed` is false in Java, where the caller commits; `asCommitted` gives the result to pass on after that. The surfaces other than Java are missing for XML records.

Every successful call MUST return, in the same form on every surface:

```json
{ "operation": "update", "baseRevision": 1, "revision": 2, "committed": true,
  "selected": 2, "affected": 1, "created": 2, "deleted": 0,
  "records": [
    { "nodeKey": 2,
      "from": "2026-01-01T00:00:00Z", "to": "2026-07-01T00:00:00Z",
      "portion": { "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z" },
      "pieces": [
        { "role": "leading",  "nodeKey": 7,  "from": "2026-01-01T00:00:00Z", "to": "2026-03-01T00:00:00Z" },
        { "role": "changed",  "nodeKey": 2,  "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z" },
        { "role": "trailing", "nodeKey": 12, "from": "2026-06-01T00:00:00Z", "to": "2026-07-01T00:00:00Z" } ] } ] }
```

`records` MUST hold each affected original once, by ascending node key, and its pieces in the order of
their validity. `portion` is the part of its validity that was changed or deleted. An unbounded end is
`null`. A delete that leaves nothing MUST still list the original, with an empty `pieces`. A selected
record that is not listed was not affected and keeps its node key. `created` and `deleted` count
records. If nothing was affected, `revision` equals `baseRevision` and `committed` is false.

### VTP-401 — One call, one revision

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`beginAtomicOperation`, `hasPendingChanges`
- **Verified by:** [ValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAtomicityTest.java); [XmlValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitAtomicityTest.java)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Applies [TXN-309](TXN-transactions-durability.md#txn-309--compound-mutation-boundary) to a batch. An index that was created or dropped and not committed is a pending change, as is a revert.

All records of a call MUST become visible together, in exactly one new revision, with every index that
describes them. If no record is affected, no revision is created. No automatic or timed commit may
happen inside the call. The call needs a writer with no pending change and MUST be refused otherwise. A
second split on the same writer before a commit MUST be refused too.

### VTP-402 — Concurrent changes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`checkPrecondition`; [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`checkWritePrecondition`; [JsonDBItem.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBItem.java)
- **Verified by:** [ValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAtomicityTest.java) and [XmlValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitAtomicityTest.java) (a Java caller); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java); [RestValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestValidTimeSplitTest.kt); [RestXmlValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestXmlValidTimeSplitTest.kt)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The split route runs the check for every named record. A Java caller runs it before the call. A split relinks the direct neighbours of its records, and the check counts a relinked record as changed ([VER-206](VER-versioning-bitemporal.md#ver-206--last-modified-revision-stamping)). The query functions run it for every item with the revision the item was read in; over REST a stale item is a 412 with the current token ([REST-211](REST-api.md#rest-211--conditional-write-failure-response)). Ordinary query updates on an item from an older revision revert the resource to that revision first; the split must not use that path.

The split MUST use the conditional check of
[TXN-311](TXN-transactions-durability.md#txn-311--conditional-write-preconditions) and
[JAPI-111](JAPI-java-api.md#japi-111--conditional-write-precondition), with the subtree form, once for
every selected record, before the first change. It MUST NOT define a second mechanism. The query
functions MUST always check against the revision of the items they were given. REST checks when the
request carries a token ([REST-204](REST-api.md#rest-204--conditional-write-token-preconditions)). A
Java caller runs the check on the writer before the call. A failed check for one record MUST fail the
call. The split MUST NOT revert the resource and MUST NOT select again on a newer revision.

### VTP-403 — Failures

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java):`changeAll`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`markRollbackOnly`
- **Verified by:** [ValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAtomicityTest.java); [XmlValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitAtomicityTest.java); [ValidTimeSplitCrashConformance.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ValidTimeSplitCrashConformance.java).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** A commit whose durability is unknown follows [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry).

The selection, the bounds, the precondition and the form of the patch MUST be checked for all records
before the first change. A refusal at this stage MUST leave the writer as it was. A failure after the
first change, including a patch operation that does not apply (`VTP0007`), MUST leave the writer
rollback-only, so that no prefix of the batch can be committed. After a crash, recovery MUST show the revision before the call
or the complete revision after it.

### VTP-501 — Indexes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonIndexController.java); [XmlIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlIndexController.java)
- **Verified by:** [ValidTimeSplitIndexDifferentialProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitIndexDifferentialProperty.java); [XmlValidTimeSplitIndexDifferentialProperty.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitIndexDifferentialProperty.java) (NAME, PATH and CAS). **Planned:** XmlValidTimeSplitIndexDifferentialProperty over the VALIDTIME index of XML.
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The split uses ordinary inserts, updates and removals, so the existing listeners maintain the indexes. Missing: the VALIDTIME index of XML ([VER-403](VER-versioning-bitemporal.md#ver-403--xml-valid-time-index)) does not exist; until then no split of an XML record has one to maintain.

After a split, every index of the resource MUST give the same answer as a scan, at the new revision and
at every older one. A split MUST work without any index and MUST NOT create one.

### VTP-502 — Bounded work

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java); [ValidTimeSplitPlanner.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitPlanner.java):`plan`
- **Verified by:** [ValidTimeSplitAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAllocationBudgetTest.java) (classifying a record allocates nothing); [ValidTimeSplitWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ValidTimeSplitWorkBudgetTest.java); [XmlValidTimeSplitWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlValidTimeSplitWorkBudgetTest.java); [ValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAtomicityTest.java) and [XmlValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitAtomicityTest.java) (a call that affects no record opens no reader).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The JSON update diff finds an array position by walking the elements before it, so the commit of a split near the end of a long array still depends on the array length. That cost belongs to every array update and is not hidden here. Each copy opens a reader of the base revision, as every subtree copy does, and the call one of its own. A call that affects no record opens none. A bound that an XML record lacks costs the namespaces of its ancestors, to find a prefix.

For `s` selected and `m` affected records, a call MUST create at most `2m` new records. Besides the
selected records, their pieces, their direct neighbours and their ancestors, it MUST NOT read any node of
the document. It MUST NOT rebuild an index. Classifying a record MUST allocate nothing. Selection by a query predicate is
counted separately. There is no fixed limit on `s`; the number of records per call is bounded by the
memory of the caller's request.

### VTP-503 — No cost for reads

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** no read path changes
- **Verified by:** [ValidTimeSplitWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ValidTimeSplitWorkBudgetTest.java); [XmlValidTimeSplitWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlValidTimeSplitWorkBudgetTest.java); existing work budgets ([CONV-301](CONV-conventions.md#conv-301--official-work-budgets)).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** More pieces are more records; a query that returns all of them does more work. This requirement is about work per record.

The split MUST NOT add a branch, lookup, page read or allocation to any read. It MUST NOT add bytes to
the disk format: a resource after a split is indistinguishable from one on which the same inserts,
updates and removals were made one by one in one transaction. Existing work budgets MUST pass without
wider bounds.

### VTP-601 — Query functions and Java service

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplit.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplit.java); [SplitValidTimePortion.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/SplitValidTimePortion.java); [ValidTimeSplitRunner.java](../bundles/sirix-query/src/main/java/io/sirix/query/ValidTimeSplitRunner.java); [ValidTimeSplitCallStage.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/ValidTimeSplitCallStage.java); [ReadOnlyQuery.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ReadOnlyQuery.java)
- **Verified by:** [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java) and [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java) (the Java service); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java); [ValidTimeSplitGuideTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ValidTimeSplitGuideTest.java) (the examples of the guide).
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** An updating expression returns nothing, so a function that returns the mapping acts at once, as `sdb:commit` does. A sequence is evaluated when it is read, so every expression with a split in it is evaluated once where it stands; a global variable, which is evaluated only if it is used, cannot be initialized with a split and is refused with `VTP0008`. The check for an updating expression reads the query and its functions, not the modules it imports. Selected items that were not read from a resource, or are of two resources, are refused with the codes the other `jn:` functions use, and by the `xn:` functions with `SIRIXDBF0005` in the namespace of `xn:`; each library takes only records of its own data model. A split with explicit commit that nobody commits is lost when the store closes, as every update of that store is; closing the JSON store commits, closing the XML store does not. Readers that the functions open follow [QRY-804](QRY-query-execution.md#qry-804--every-reader-a-query-opens-has-one-owner).

These functions MUST exist, with the same meaning for JSON (`jn:`) and XML (`xn:`):

```xquery
jn:update-valid-time-portion($records, $from as xs:string?, $to as xs:string?, $patch) as object()
jn:delete-valid-time-portion($records, $from as xs:string?, $to as xs:string?) as object()
```

```xquery
let $alice := for $r in jn:doc('crm','customers')[] where $r.id = 'alice' return $r
return jn:update-valid-time-portion($alice, '2026-03-01T00:00:00Z', '2026-06-01T00:00:00Z',
                                    [{"op": "replace", "path": "/city", "value": "Munich"}])
```

A call MUST run exactly once, even if its result is not used, and MUST return the mapping of VTP-305;
`xn:` functions return the same JSON object. With automatic commit it MUST commit its own revision. With
explicit commit it stages the split in the session's writer, reports `committed: false` and
the pending revision, and waits for the user's commit. Items the query already holds keep showing their
own revision. An empty `$records` MUST return zero counts, null revisions and an empty `records`.

A query that contains a split and also an updating expression MUST be refused before it runs. A second
split of the same resource in one query MUST be refused, and the error MUST name the revision
the first one committed: the whole selection belongs into one call, not into a loop.

The functions are writes. They MUST pass the mutation authorization, be refused in a result window
([REST-219](REST-api.md#rest-219--no-result-window-on-a-mutating-query)) and be refused by the read-only
MCP tool.

The Java service MUST take the caller's writer, a primitive array of node keys with offset and length,
the range and, for an update, a patch compiled once. It MUST validate its arguments, MUST NOT commit,
roll back or close the writer, and MUST return the mapping with `committed: false`. It is a new type;
no existing public interface gets a new abstract method. The query functions and REST MUST call it
and MUST NOT contain split logic.

### VTP-602 — REST

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplitHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ValidTimeSplitHandler.kt); [ValidTimeSplitRequest.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ValidTimeSplitRequest.kt); [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt); [openapi.yaml](../bundles/sirix-rest-api/src/main/resources/openapi.yaml)
- **Verified by:** [RestValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestValidTimeSplitTest.kt); [RestXmlValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestXmlValidTimeSplitTest.kt); [ValidTimeSplitGuideRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ValidTimeSplitGuideRestTest.kt) (the examples of the guide)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** The data model of the resource decides which patch the body holds. `PUT` ignores the valid-time parameters for an XML resource ([REST-225](REST-api.md#rest-225--valid-time-parameters-when-creating-an-xml-resource), proposed); a query with `xn:store` sets the paths, over REST too. A repeated member of the body is refused with 400, and so is every query parameter. The role is decided by `operation` alone, before the rest of the body is checked.

`POST /{database}/{resource}/valid-time/split` MUST accept this body for JSON and XML resources and
require the role of a node update for `update` and of a node delete for `delete`:

```json
{ "operation": "update", "nodeKeys": [2, 9],
  "from": "2026-03-01T00:00:00Z", "to": "2026-06-01T00:00:00Z",
  "patch": [{ "op": "replace", "path": "/city", "value": "Munich" }],
  "commitMessage": "late report of a move" }
```

`operation`, a non-empty `nodeKeys`, `from` and `to` are required; `from` and `to` may be `null`.
`patch` is required for `update` and refused for `delete`. `commitMessage` is optional. An unknown
member MUST be refused with 400.

`If-Match` MUST follow REST-204: one token for the request, checked for every named node, 412 with the
current token if any was changed or is gone, and 428 where the resource requires preconditions.
Without a token, a node key that does not exist MUST give 404. Success MUST return 200 with the mapping
and the token of the current head as `ETag`, also when nothing was affected.

### VTP-603 — Errors

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeSplitError.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitError.java); [ValidTimeSplitException.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitException.java); [REST-209](REST-api.md#rest-209--error-status-and-safe-response)
- **Verified by:** [ValidTimeSplitErrorTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitErrorTest.java); [ValidTimeSplitExceptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitExceptionTest.java); [ValidTimeRangeTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeRangeTest.java); [StoredValidityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/StoredValidityTest.java); [JsonValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/JsonValidTimeSplitTest.java); [XmlValidTimeSplitTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitTest.java); [XmlValidTimeSplitPatchTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitPatchTest.java); [ValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/ValidTimeSplitAtomicityTest.java); [XmlValidTimeSplitAtomicityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/validtime/XmlValidTimeSplitAtomicityTest.java); [ValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSplitFunctionsTest.java); [XmlValidTimeSplitFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeSplitFunctionsTest.java); [RestValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestValidTimeSplitTest.kt); [RestXmlValidTimeSplitTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestXmlValidTimeSplitTest.kt)
- **Evidence class:** code+test (local execution); decided target has unverified implementation gaps
- **Gap/note:** Queries raise the code as a QName in the Sirix namespace (`https://sirix.io`); Java exceptions carry it; REST puts it into the existing error envelope. Java raises all codes in this order for both data models. The REST statuses are those of the split route, which opens its own writer and so never raises `VTP0008`. An error of a query keeps the 400 of [REST-209](REST-api.md#rest-209--error-status-and-safe-response), also with a code of this table.

| Code | Meaning | REST |
|---|---|---|
| `VTP0001` | the portion is empty or reversed | 400 |
| `VTP0002` | an end of the portion is not a valid instant | 400 |
| `VTP0003` | a selected record has an invalid or duplicate bound, or no finite bound | 422 |
| `VTP0004` | a selected node is not a splittable record, or contains another one | 422 |
| `VTP0005` | the resource has no valid-time paths | 422 |
| `VTP0006` | the patch is malformed or names a bound | 400 |
| `VTP0007` | the patch does not apply to an affected record, or a `test` failed | 422 |
| `VTP0008` | the writer has pending changes, a second split, or a split mixed with updates | 409 |

The message MUST name the record's node key where one record is at fault. If several errors apply, the
first of this order MUST be reported: authorization, request form (`0001`, `0002`, `0006`), writer
(`0008`), precondition or missing node, `0005`, `0004`, `0003`, `0007`; within one code, the lowest
node key. Stale items raise the error of JAPI-111, not a code of this table.

## Examples

`Jan`, `Mar` … stand for the first instant of that month in 2026, UTC. The JSON record is

```json
[{ "id": "r1", "validFrom": Jan, "validTo": Jul, "city": "Berlin" }]
```

with node key 2; its members have the keys 3 to 6. The patch sets `city` to "Munich". *(2)* is a node
key. A diff entry `update 5` means "value of node 5 updated".

### Update

| # | Case | Portion | Result in order | Diff of the two revisions |
|---|---|---|---|---|
| 1 | overlap at the start | Jan–Mar | Jan–Mar Munich *(2)*, Mar–Jul Berlin *(7)* | update 5 (`validTo`), update 6 (`city`), insert 7 |
| 2 | in the middle | Mar–Jun | Jan–Mar Berlin *(7)*, Mar–Jun Munich *(2)*, Jun–Jul Berlin *(12)* | insert 7, update 4, 5, 6, insert 12 |
| 3 | at the end | Jun–`null` | Jan–Jun Berlin *(7)*, Jun–Jul Munich *(2)* | insert 7, update 4, 6 |
| 4 | exact cover | Jan–Jul | Jan–Jul Munich *(2)* | update 6 |
| 5 | disjoint, touching | Jul–`null` | unchanged *(2)* | no new revision |
| 6 | open-ended record: `validTo` absent | Mar–Jun | Jan–Mar Berlin *(6)*, Mar–Jun Munich *(2)*, Jun–open Berlin *(11)* | insert 6, update 4, 5, insert of member `validTo` in 2, insert 11 |
| 7 | open-ended record: stored `"validTo": null` | Mar–Jun | Jan–Mar Berlin *(7)*, Mar–Jun Munich *(2)*, Jun–`null` Berlin *(13)*; `validTo` stays the third member in every piece | insert 7, update 4, replace member 5 by 18 (`null` becomes Jun), update 6, insert 13 |
| 8 | patch changes nothing | Mar–Jun | as 2, all Berlin | as 2 without update 6 |
| 9 | three records selected: r1; r2 May–Jul *(7)*; r3 Aug–open *(12)* | Mar–Jun | r1: *(16)*, *(2)*, *(21)*; r2: May–Jun Munich *(7)*, Jun–Jul Berlin *(26)*; r3 unchanged | one revision with all entries of r1 and r2; none for r3 |
| 10 | example 2, then all three pieces again with "Hamburg" | Apr–May | *(7)* unchanged, Mar–Apr Munich *(17)*, Apr–May Hamburg *(2)*, May–Jun Munich *(22)*, *(12)* unchanged | insert 17, update 4, 5, 6, insert 22 |

In example 10 record 2 still has one unbroken history: Berlin for Jan–Jul, Munich for Mar–Jun, Hamburg
for Apr–May.

### Delete

| # | Case | Portion | Result in order | Diff of the two revisions |
|---|---|---|---|---|
| 11 | start | `null`–Mar | Mar–Jul Berlin *(7)* | replace 2 by 7 |
| 12 | middle | Mar–Jun | Jan–Mar Berlin *(7)*, Jun–Jul Berlin *(12)* | insert 7, insert 12, delete 2 |
| 13 | end | Jun–`null` | Jan–Jun Berlin *(7)* | replace 2 by 7 |
| 14 | exact cover or more | `null`–`null` | nothing; response lists 2 with `pieces: []` | delete 2 |
| 15 | disjoint | Jul–`null` | unchanged *(2)* | no new revision |

A stored null behaves the same way in a delete: with the portion Mar–Jun, the record of example 7 leaves
Jan–Mar *(7)* and Jun–`null` *(13)*.

### XML

`<crm><c id="1" validFrom="Jan" validTo="Jul"><city>Berlin</city>note<b>x</b><!--k--></c></crm>`; the
record has node key 2, its attributes 3 to 5. All cases above hold with the same bounds and roles. Keys
differ because the record has more nodes.

| # | Case | Portion | Result in order | `xn:diff` |
|---|---|---|---|---|
| 16 | update, start | Jan–Mar | Jan–Mar Munich *(2)*, Mar–Jul Berlin *(12)* | replace value of 5 and of the text in `city`, insert the new element |
| 17 | update, middle | Mar–Jun | *(12)*, *(2)*, *(22)*; text, `<b>` and comment in every piece | insert, replace values of 4, 5 and the text, insert |
| 18 | update of an open-ended `t:c` with a prefixed attribute `t:k` | Mar–`null` | Jan–Mar Berlin *(9)*, Mar–open Munich *(4)*; both keep `t:k`, no namespace is declared again | insert, replace values |
| 19 | delete, middle, record between the texts `a` and `b` | Mar–Jun | `a`, Jan–Mar *(14)*, Jun–Jul *(24)*, `b` | insert before 3, replace node 3 |
| 20 | delete, exact cover, same document | `null`–`null` | one text `ab` | replace value of the first text, delete 3, delete the second text |
| 21 | record is the document element | any | `VTP0004` | no new revision |

### Refused

None of these creates a revision.

| # | Input | Error |
|---|---|---|
| 22 | portion Mar–Mar, or Jun–Mar | `VTP0001` |
| 23 | `from` = `"2026-03-01"`, `"soon"` or `"2026-03-01T00:00:00.0000001Z"` | `VTP0002` |
| 24 | REST body without `to` | 400 |
| 25 | stored `validTo` is `"soon"`, a number, equal to `validFrom`, or before it; in XML also `validTo=""` | `VTP0003` |
| 26 | record without a finite bound: both absent, both null, or one of each | `VTP0003` |
| 27 | example 9 where r3 has `validTo` = `"soon"` | `VTP0003` naming r3; r1 and r2 unchanged |
| 28 | patch path `/validTo` | `VTP0006` |
| 29 | `replace` of `/zip`, which the record does not have | `VTP0007` |
| 30 | another session changed record 2 after it was read | JAPI-111 error; 412 in REST |

## Test plan

Tests are written from the requirements before the code
([CONV-103](CONV-conventions.md#conv-103--specification-before-implementation)). All of them
exist for JSON and XML records, except those of the VALIDTIME index of XML.

| Test | Checks |
|---|---|
| ValidTimeSplitPlannerTest | every row of VTP-201 for all orderings of four endpoints, bounded and unbounded |
| ValidTimeBoundsTest, ValidTimeBoundsProperty | accepted and refused text, by example, by every one-character change and at random, against the JDK's parser; canonical text of new edges |
| ValidTimeRangeTest | each factory, `VTP0001` and `VTP0002` with the end at fault, no rounding |
| ValidTimeSplitErrorTest, ValidTimeSplitExceptionTest | the eight codes; each exception carries its code |
| StoredValidityTest | an absent bound and a stored null; every `VTP0003` that the text of the bounds decides, with the node key |
| ValidTimeSplitAllocationBudgetTest | reading and classifying a record allocates nothing ([CONV-306](CONV-conventions.md#conv-306--exact-zero-allocation-budgets)) |
| ValidTimeSplitOracleProperty (jqwik) | random records, portions and repeated splits, JSON and XML, weighted towards equal and touching endpoints. The oracle is a list of (key, start, end, content) in the test: for every endpoint and every midpoint between endpoints it looks up which content is valid. It calls no product code. Also: total validity is conserved, keys follow VTP-301 and 302, the result does not depend on the order of the keys |
| JsonValidTimeSplitTest | examples 1–15 with exact keys and responses; a stored null at either end, moved and not moved, in update and delete; both bounds null refused; nested arrays; every value type in a copied payload; every refusal of VTP-101 and 103 |
| XmlValidTimeSplitTest | examples 16–21; attribute and child-element bounds; an empty attribute and an empty bound element refused; the same prefix for two namespaces and two prefixes for one; adjacent text; processing instructions; leading, trailing and white-space-only text and an empty comment in every piece |
| ValidTimeSplitPatchTest, XmlValidTimeSplitPatchTest | each operation on both models; each refusal; a failing `test` on the last record changes nothing |
| ValidTimeSplitPatchProperty, XmlValidTimeSplitPatchProperty (jqwik) | random records and patches against a plain tree: the same result or the same refused operation; a member that no operation replaces or removes keeps its node key |
| ValidTimeSplitDiffTest, XmlDiffValidTimeSplitTest | the diff column of the examples; applying the diff to the old revision gives the new one, for the last sibling too |
| ValidTimeSplitIndexDifferentialProperty, XmlValidTimeSplitIndexDifferentialProperty (jqwik) | random splits with commits, rollbacks, a revert and a cold reopen; at every revision VALIDTIME, CAS, NAME and PATH indexes and projections agree with the scan |
| ValidTimeSplitAtomicityTest, XmlValidTimeSplitAtomicityTest | a fault injected after each mutation of a three-record batch: nothing visible, writer rollback-only, next writer works; refusals before the first change leave the writer usable; dirty writer, second split; two sessions with a change to a selected record and to an unrelated one |
| ValidTimeSplitCrashConformance | the existing crash harness, killed at every storage write of a split commit: old or complete new revision, indexes agree |
| ValidTimeSplitWorkBudgetTest, XmlValidTimeSplitWorkBudgetTest | record reads and created records do not grow with the number of unrelated records; temporal and plain reads do the same work per record after a split as on a resource built with the same records; a call that affects nothing leaves no trace, and a split leaves the nodes, hashes and file size of the same changes made one by one |
| ValidTimeSplitFunctionsTest, XmlValidTimeSplitFunctionsTest | both libraries; unused result; loop; mixed updates; explicit commit; older items with and without a conflicting change, and no revert; empty selection; read-only MCP; result window |
| RestValidTimeSplitTest, RestXmlValidTimeSplitTest | body rules, roles, every status of VTP-603, token kinds of REST-204, `ETag` after success and after no change; the OpenAPI description matches |
| ValidTimeSplitGuideTest, ValidTimeSplitGuideRestTest | every query, Java example and `curl` call of the user guide gives the result the guide shows |

Mistakes the tests must catch: `<` for `<=` at either end, a clone taken after the original was
patched, the patch applied to a neighbour, old and new keys swapped, an unbounded end treated as a
large number, and a new piece selected again.

## Deferred work

- **Stored origin links.** 1.0 returns the mapping once and stores nothing. A later release can store
  it without breaking 1.0 files, through the existing extension mechanism: an optional, kind-local
  entry in the page extensions of the revision root that points to the links, together with one new
  `readOnlyCompat` bit. A 1.0 reader skips the entry and reads the data correctly; a 1.0 writer sees
  the unknown bit and refuses to write instead of dropping the links. The last-revert entry of
  [FMT-209](FMT-disk-format.md#fmt-209--conditional-write-resource-metadata) already works this way, and
  [FMT-403](FMT-disk-format.md#fmt-403--compatibility-after-10) allows such an addition. Splits made
  before that release would have no stored links.
- Query syntax for the split, computed values, array elements in patches.
- JSON records outside arrays, and bounds below a nested object.
- Merging adjacent equal pieces, and a constraint against overlapping validity per business key.

## Traceability

| Requirement | Verification (planned where the status is proposed) | Status |
|---|---|---|
| VTP-101 | JsonValidTimeSplitTest; XmlValidTimeSplitTest | partial |
| VTP-102 | ValidTimeRangeTest; ValidTimeBoundsTest; ValidTimeBoundsProperty; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; RestValidTimeSplitTest | partial |
| VTP-103 | StoredValidityTest; ValidTimeBoundsTest; ValidTimeBoundsProperty; JsonValidTimeSplitTest; XmlValidTimeSplitTest | partial |
| VTP-104 | ValidTimeSplitOracleProperty; JsonValidTimeSplitTest; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest | partial |
| VTP-201 | ValidTimeSplitPlannerTest; ValidTimeSplitOracleProperty; JsonValidTimeSplitTest; XmlValidTimeSplitTest | partial |
| VTP-202 | ValidTimeSplitIndexDifferentialProperty; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; ValidTimeSplitGuideTest | partial |
| VTP-203 | ValidTimeSplitPatchTest; ValidTimeSplitPatchProperty; XmlValidTimeSplitPatchTest; XmlValidTimeSplitPatchProperty | partial |
| VTP-204 | JsonValidTimeSplitTest; XmlValidTimeSplitTest | partial |
| VTP-301, VTP-302 | JsonValidTimeSplitTest; XmlValidTimeSplitTest; ValidTimeSplitOracleProperty | partial |
| VTP-304 | ValidTimeSplitDiffTest; XmlDiffValidTimeSplitTest; XmlValidTimeSplitTest | partial |
| VTP-305 | JsonValidTimeSplitTest; XmlValidTimeSplitTest; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; RestValidTimeSplitTest; RestXmlValidTimeSplitTest | partial |
| VTP-401 | ValidTimeSplitAtomicityTest; XmlValidTimeSplitAtomicityTest | partial |
| VTP-402 | ValidTimeSplitAtomicityTest; XmlValidTimeSplitAtomicityTest; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; RestValidTimeSplitTest; RestXmlValidTimeSplitTest | partial |
| VTP-403 | ValidTimeSplitAtomicityTest; XmlValidTimeSplitAtomicityTest; ValidTimeSplitCrashConformance | partial |
| VTP-501 | ValidTimeSplitIndexDifferentialProperty; XmlValidTimeSplitIndexDifferentialProperty (planned: the VALIDTIME index of XML) | partial |
| VTP-502 | ValidTimeSplitAllocationBudgetTest; ValidTimeSplitWorkBudgetTest; XmlValidTimeSplitWorkBudgetTest; ValidTimeSplitAtomicityTest; XmlValidTimeSplitAtomicityTest | partial |
| VTP-503 | ValidTimeSplitWorkBudgetTest; XmlValidTimeSplitWorkBudgetTest | partial |
| VTP-601 | JsonValidTimeSplitTest and XmlValidTimeSplitTest (Java service); ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; ValidTimeSplitGuideTest | partial |
| VTP-602 | RestValidTimeSplitTest; RestXmlValidTimeSplitTest; ValidTimeSplitGuideRestTest | partial |
| VTP-603 | ValidTimeSplitErrorTest; ValidTimeSplitExceptionTest; ValidTimeRangeTest; StoredValidityTest; JsonValidTimeSplitTest; XmlValidTimeSplitTest; XmlValidTimeSplitPatchTest; ValidTimeSplitAtomicityTest; XmlValidTimeSplitAtomicityTest; ValidTimeSplitFunctionsTest; XmlValidTimeSplitFunctionsTest; RestValidTimeSplitTest; RestXmlValidTimeSplitTest | partial |
