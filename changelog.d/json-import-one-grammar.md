---
section: Fixed
---
- **Malformed JSON.** `createParallel` stored `[{"a":}]` as `[{}]` and dropped the second array of `[1][2]` without an
  error; the REST upload stored `[{"a":}]` as `[{}]` too and took several documents; a load by a Jackson parser read comments, single quotes and leading zeros, and stopped behind the first array as well.
  Every import now takes the same texts: one value under RFC 8259 (an array, an object, or a single string, number, boolean or null, which only REST used to take), at most 255 levels deep, with numbers of at
  most 1,023 characters ([TXN-922](spec/TXN-transactions-durability.md#txn-922--every-import-of-json-takes-the-same-texts)). It refuses
  `TRUE`, `\'` and raw control characters in a string, which the ordinary load used to take. A partitioned import refuses a surplus comma.
