# Bug: The libsirix link published the facade without the engine image

- Fix / issue: libsirix shared build ([#1438](https://github.com/sirixdb/sirix/issues/1438)),
  [NATIVE-507](../../spec/NATIVE-embedded-c-api.md#native-507--loadable-binary-and-engine-probe).
  Caught on the first real build, before the target was committed.
- Symptom: `libsirix.so.0` was 14 KiB. It exported exactly the 30 inventory symbols, carried the
  right SONAME, answered the identity functions and refused every other call, so the export,
  identity, dependency, host-path, manifest and loader checks all passed. The probe link of the
  same build was 78 MiB. The published binary held no storage or query engine, and its size and
  host-path reports described an empty shell.
- Trigger: Replace GraalVM's linker version script with the library's own export list and add the
  facade object, leaving the rest of GraalVM's shared link unchanged.
- Root cause: GraalVM's link passes `--gc-sections`. A shared link keeps a section only if an
  exported symbol reaches it. GraalVM's own list exports the isolate functions and entry points,
  which root the image's code and heap sections. The library's list exports only the facade, and
  the preview facade calls nothing in the image, so the linker collected the whole image object
  and every static-library member it would have pulled in. The link succeeded without a warning.
- Why tests missed it: Every check compared names and properties of what was present. None
  required the image to be present. The fixture in the unit tests had the same shape, a stand-in
  image object that the facade did not reference, and its image was dropped as well, unnoticed.
- Regression test: `LinkDriverTest.test_a_link_without_roots_publishes_the_facade_alone_and_is_rejected`
  links the pre-fix command and requires `image_problems` to report every dropped section;
  `test_the_published_binary_holds_the_image_of_the_probe_link` and the `probe_link_problems`
  cases (a missing root, no roots, a foreign option) pass on the fixed driver. On the real build,
  `NativeLibraryArtifact` compares the published binary's code, data and image-heap sections with
  the probe link's. Before the fix that comparison reports `.text`, `.rodata`, `.data` and
  `.svm_heap`; after it the two binaries hold the same image.
- Lesson: [A check of what is present passes on an empty artifact](../LESSONS.md#lessons-from-failures).
  When an artifact is defined by what it exposes, also assert what it contains.
