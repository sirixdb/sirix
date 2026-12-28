# Fixed-key partial extraction under C2

- **Fix**  Remove the unused Java partial-key mapping and standalone extractor.
  The live node contract is [HOT §2.6](../HOT_INDEX_SPECIFICATION.md#26-partial-keys-and-routing).
- **Symptom**  Four public helper methods could return zero instead of two. No production
  caller, wrong database result or changed stored byte was found.
- **Trigger**  On Java 25.0.3 C2, compile a caller that passes a literal single byte 0x80 to
  the standalone extractor, with byte position zero and a variable mask selecting the high
  bit and one lower bit. The high bit must become bit one. Mapping a single high bit plus
  another bit and asking for the matching mask or the one-bit prefix failed the same way.
- **Root cause**  The compiler inferred an incorrect range for the intrinsic with a constant
  source and variable mask. The helper let that result determine the partial key. Disabling
  the intrinsic restores the answer but makes general-purpose compression expensive in
  frequently executed searches.
- **Why tests missed it**  Ordinary tests passed arrays populated at runtime or ran too few
  calls for the caller to reach C2. Some checked only that the result was nonnegative.
- **Regression**  At cc942d754f an isolated caller, warmed for 20,000 calls with
  `-Xbatch -XX:-TieredCompilation -XX:CompileThreshold=1000`, summed 10,000 results per
  helper. All four sums were zero with the intrinsic enabled and 20,000 with it disabled.
  The faulty API has been removed. Run
  `./gradlew :sirix-core:test --tests '*HOTNavigationPropertyTest'` for the retained node
  path, including `fixedHighBitKeepsItsSignificance`, exhaustive byte masks and a bit-by-bit oracle.
- **[Lesson](../LESSONS.md)**  Exercise both fixed and varying inputs in a compiled caller,
  and compare answers and work with the intrinsic disabled.
