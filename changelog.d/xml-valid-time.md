---
section: Added
---
- **Valid time for XML resources** - `xn:store` and `xn:load` take `validFromPath`, `validToPath` and
  `useConventionalValidTime`, and `xn:valid-at($coll, $res, $validTime)` and
  `xn:open-bitemporal($coll, $res, $transactionTime, $validTime)` return the records valid at a point,
  with the meaning of the `jn:` functions of the same name. A record is an element child of the
  document element. Its bounds are attributes (`@validFrom`, `@Q{uri}validFrom`) or direct child
  elements (`validFrom`, `Q{uri}validFrom`), and they are read as JSON bounds are: a missing or
  unparseable bound is unbounded, and a record without any bound never matches. `sdb:valid-from` and
  `sdb:valid-to` answer for XML elements too. Both functions scan the revision; there is no index for
  XML yet, so `autoCreateValidTimeIndex` is refused as an unknown option. The disk format does not
  change
  ([VER-402](spec/VER-versioning-bitemporal.md#ver-402--xml-valid-time-records),
  [CONF-112](spec/CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource),
  [QRY-910](spec/QRY-query-execution.md#qry-910--xml-temporal-functions)).
