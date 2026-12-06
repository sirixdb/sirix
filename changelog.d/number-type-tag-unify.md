---
section: Changed
---
- **One number type tag table for every encoding (FMT-219).** The slotted-heap image of
  `NUMBER_VALUE` numbered the six number types with its own table (Integer 0, Long 1, Float 2,
  Double 3, BigDecimal 4, BigInteger 5), while the record codec, the fused `OBJECT_NAMED_NUMBER`
  image and every page-level reader used Double 0, Float 1, Integer 2, Long 3, BigInteger 4,
  BigDecimal 5. Every writer and reader now uses that second table through
  `io.sirix.node.NumberTypeTag`, and the heap table is gone. The `BigInteger` and `BigDecimal`
  bodies of that image also took the record codec's layout, so a number payload is now the same
  bytes in every encoding. This changes the persisted bytes of every `NUMBER_VALUE` record; under
  the single 1.0 format (FMT-401) stores written before this change are not readable. A number
  payload with a tag outside the table is now refused with a `SirixIOException` naming the tag,
  where the record codec threw an `AssertionError`. The columnar page extractor, which decoded
  `NUMBER_VALUE` payloads with the codec table, now returns the stored values. The unused public
  abstract class `io.sirix.node.json.AbstractNumberNode` is removed, because its number decoder
  had no subclass or caller and contradicted the FMT-219 bodies
  ([write-up](docs/postmortems/2026-12-06-number-value-heap-tag-table.md)).
