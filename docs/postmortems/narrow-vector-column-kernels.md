# Bug: vectors of two values were slower than the loop and allocated

- Fix / issue: [#1482](https://github.com/sirixdb/sirix/issues/1482), second half;
  [CONV-311](../../spec/CONV-conventions.md#conv-311--kernels-that-follow-the-processors-vector-width).
- Symptom: on a processor whose widest vectors have 128 bits, scans of packed columns cost more than the
  plain loop next to them in the same method. With 16-byte vectors on x86, one scan of about 1,000 packed
  values also allocated between 325 KB and 6.8 MB.
- Trigger: any count, sum, selection or decoding of a bit-packed column with `-XX:MaxVectorSize=16`, or the
  match word of 64 projection values. No unusual data is needed.
- Root cause: the kernels were written and measured with four and eight values per vector, and each took the
  widest species of the processor without asking whether it is wide enough. Unpacking needs two loads, two
  rearrangements and three shifts per vector, and a comparison needs its mask moved to a general register.
  Two values per vector do not pay for that. On x86, C2 has no instructions for some of these steps with 128
  bits; the Vector API then runs them in Java code, which creates an object per step.
- Why tests missed it: the suites compared results, which were right at every width. The allocation budgets
  ran at the width of the machine, 256 or 512 bits in CI. One lane with 16-byte vectors existed, but only for
  the HOT leaf codec.
- Regression test: `NarrowVectorColumnAllocationTest` and `NarrowVectorMatchWordAllocationTest`, run by
  `./gradlew :sirix-core:narrowVectorColumnAllocationTest`. On the kernels before the change all 19 cases fail
  with "must allocate nothing"; after it they pass. The times are in
  [VECTOR_WIDTHS.md](../bench/VECTOR_WIDTHS.md).
- Lesson: measure a kernel that follows the processor at every width a processor can have, against its own
  loop. See the [lesson fragment](../lessons.d/narrow-vector-column-kernels.md).
