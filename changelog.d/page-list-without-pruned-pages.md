---
section: Fixed
---
- **A query could make a later query miss records.** An example with orders, in a resource without path statistics:

  ```
  count(for $o in jn:doc('shop','orders')[] where $o.total lt 5 and contains($o.note, 'gift') return $o)
  count(for $o in jn:doc('shop','orders')[] where $o.total ge 5 return $o)
  ```

  Run alone, the second query counted every order of 5 and more. Run behind the first one it counted too few, without an
  error: in a test it found 336 of 1,495 records. The first query left out the data pages that hold no order below 5,
  which is right, but noted them as pages without the field `total`, and every later count, sum or group by `total` skipped
  them. It lasted for this revision until the process ended. Needed were a comparison of the field with a number and a
  second condition that the column scan does not decide, such as `contains`. A resource that a query creates keeps path
  statistics and was not affected, unless they are turned off; one made by the Java API or by REST has none unless they are
  asked for. Nothing wrong was stored: after the update the same queries answer in full
  ([QRY-209](spec/QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision)).
