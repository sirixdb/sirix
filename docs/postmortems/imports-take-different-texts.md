# Bug: imports of JSON take different texts

- Fix / issue: the change of 2027-01-01 that adds TXN-922
- Symptom: `createParallel` stored `[{"a":}]` as `[{}]`, `[1,,2]` as `[1,2]` and `[01]` as `[1]`, and of `[1][2]` it kept
  the first array. Nothing was reported. A load by a Jackson parser read comments, single quotes, names without quotes, leading
  zeros and NaN, and lost everything behind the first document. The ordinary load took `TRUE`, `"\'"` and raw control characters in
  strings. The REST upload, which reads with the non-blocking parser of Jackson, stored `{"a":}` as `{}`, took `{"a":1,}` if the
  network cut the body behind the comma, and took several documents. Blanks behind a document were refused by none of them, a byte order mark by some.
  A document that is a single string, number, boolean or null was taken by REST only. A partitioned import dropped a control
  character behind the last record.
- Trigger: any of these texts. No size, seed or thread is needed.
- Root cause: two readers were written for speed and trusted their input. The slicer of the parallel import skipped `,` and
  `:` as if they were blanks and stopped at the first `]` of depth 0; the scanner of its builders did the same and left "strictness" to an assembler
  that had none. The Jackson factory was made lenient to equal Gson, and stayed so when Gson was made strict (TXN-921).
- Why tests missed it: the oracle of the bulk imports compared stores for valid documents only. The test of refused texts ran
  with one of the routes.
- Repair: the scanner of the builders checks the whole grammar with a state of one int and one bit for each level. It no longer looks
  ahead for the colon of a name. The slicer checks only what no builder sees: one comma between two chunks, and blanks behind the array. Its
  loop over the bytes is unchanged.
  A single value is a document on every route. The first form of this repair refused it everywhere, which broke
  [REST-210](../../spec/REST-api.md); the REST suite, run last, found it.
  The upload checks the sign in front of each closing bracket itself, since Jackson 2 does not.
- Regression test: `JsonImportRoutesPropertyTest` compares every route with a reader written from the grammar, for more than 200 texts
  and for random ones, and cuts short texts at every byte into reads and chunks. Before the repair it failed in 54 texts and both properties.
  `JsonBodyParserTest.aBodyIsTakenAsEveryOtherImportTakesIt` runs the same texts through the upload.
  `SingleValueDocumentTest` compares an imported single value with one that the cursor inserted, for every kind of hash.
- Lesson: [LESSONS.md](../LESSONS.md), "one input, several readers"
