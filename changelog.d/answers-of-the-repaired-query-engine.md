---
section: Changed
---
- **Answers that change with the repaired query engine, and three rules that were chosen.** An update that fails changes
  nothing. What the change costs is in [QUERY_ENGINE_COSTS.md](docs/QUERY_ENGINE_COSTS.md).

  | Query | Before | Now | Why |
  | --- | --- | --- | --- |
  | `insert json (1,2) into $o.l`, `append json (1,2) into $o.l`, with `$o.l` = `[]` | `[[1,2]]` | `[1,2]` | each item of the sequence becomes one member |
  | rename, delete or replace of a member that is not there | no effect | error `jerr:JNUP0016` | JSONiq updates |
  | `insert json {"a":2} into $o`, and `$o` has an `a` | no effect | error `jerr:JNUP0006` | an object has a name once |
  | two inserts of one name into one object in one query | both stored | error `jerr:JNUP0005` | the same |
  | `{"a":xs:double('NaN')}`, `[xs:double('INF')]`, `jn:parse('{"a":1e400}')` as output | `NaN`, `INF` | error `err:SERE0020` | JSON has no such number |
  | `xs:double('-0') eq 0` and `xs:double('-0') lt 0` | `false` and `true` | `true` and `false` | `op:numeric-equal` |
  | `fn:false() < fn:true()`, also in a condition; a scan of a CAS index was right before | `false` | `true` | `op:boolean-less-than` |
  | `xs:date('2024-01-01') eq xs:date('2024-01-01Z')` | `false` | `true` | the implicit timezone is UTC |
  | `xs:dateTime('2024-01-01T00:00:00') lt xs:dateTime('2024-01-01T00:00:00Z')` | `true` | `false` | the same |
  | `"a&amp;b"` between double quotes | `a&amp;b` | `a&b` | a reference stands for its character |
  | `"a&para;b"` | `a&para;b` | error `err:XPST0003` | XQuery knows five named references; write `&amp;para;` |
  | `<r><!-- note --></r>`, constructed or inserted | `<!--  note  -->` | `<!-- note -->` | a comment keeps its text |
  | U+0085 and U+2028 in the text of a query | line feed | kept | line ends of XML 1.0 |
  | `$b/ancestor::*[1]`, `$b/preceding::p[1]` in stored XML | the root element, the first `p` of the document | the parent, the nearest `p` before `$b` | an axis that goes back counts from the context node |
  | `let $r := <r><a/></r> return $r/a` with an XML store | `ClassCastException` | `<a/>` | |
  | *Chosen:* a function that SirixDB and the engine both have, such as `jn:load` | the one that was loaded first | the one of SirixDB | [JAPI-322](spec/JAPI-java-api.md#japi-322--the-functions-of-sirix-come-before-those-of-the-engine) |
  | *Chosen:* one query updates items of two revisions of one resource | the updates of one revision were lost | error `sdb:SIRIXDBF0009`, nothing is stored | [QRY-950](spec/QRY-query-execution.md#qry-950--the-updates-of-a-query-make-one-change), clause 3 |
  | *Chosen:* `insert json {} into $o` | no new revision | no new revision | the same: an object without members is no update |
