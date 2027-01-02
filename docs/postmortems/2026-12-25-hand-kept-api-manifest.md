# Bug: the stable API manifest did not match the code

- Fix / issue: [#1363](https://github.com/sirixdb/sirix/issues/1363);
  [JAPI-119](../../spec/JAPI-java-api.md#japi-119--the-inventory-is-generated-from-the-compiled-classes),
  [JAPI-120](../../spec/JAPI-java-api.md#japi-120--freezing-a-release-and-comparing-later-ones-with-it)
- Symptom: `spec/JAPI-stable-api-manifest.md` is the list of what 1.0 promises. It pinned 62 source
  files by SHA-256; 13 of the pins no longer matched. 27 public or protected members of listed types
  were not in it, among them `Database.beginResourceReplacement`, `Databases.shutdown` and
  `Axis.close`, and 13 engine types that stable signatures expose had no tier. No check failed. Freezing 1.0
  from this list would have left members unclassified that users can call.
- Trigger: any pull request that changes a listed type and does not edit the list. Commits
  9d82482c, e5513c0a, 2a269da8, 9e171e76, 34aa4088, c317f6c6, 295c5cf2 and 25cb3ddf each did.
  Five days later the list had drifted again: on the storage base of 30 December it still gave the
  old parameters of `VersioningType.bumpHOTPageFragmentChain` and `copySlotPreservingMetadata`. The
  generator refused both by name.
- Root cause: the list was a copy of the sources, made by hand, with nothing that compared the two. The
  checksums could show that a file had changed but no job read them, and they could not say which
  member. For six types, `ResourceConfiguration` among them, the checksum had been refreshed and the
  missing members had not been added. Signatures were copied from source text, so members inherited from an unlisted supertype were
  invisible: `concat(String...)`, which four stable exceptions inherit from `SirixRuntimeException`, was
  never listed.
- Why tests missed it: two tests read the manifest, each for the members of its own feature. The
  gap was written down in the specification as future work ("compiled signatures and transitive-type
  closure still need verification") and in no test.
- Regression test: `CommittedManifestTest.manifestIsUpToDate`
  (`./gradlew :sirix-api-manifest:test`). With `beginResourceReplacement` removed from the committed list
  it fails with `io.sirix.api.Database: in the code and not in the manifest: [undecided]
  io.sirix.api.ResourceReplacement beginResourceReplacement(String);` and passes with the generated list.
  `ManifestPropertyTest` checks the inventory of random classes against a plain model.
- Lesson: [A list of what the code contains is generated or it is wrong](../LESSONS.md); see the
  fragment `docs/lessons.d/generated-api-manifest.md`.
- Found while fixing it, each with a test. (1) A public class that extends a package-private one gets
  a synthetic bridge for each inherited public method; hiding inherited members behind every
  synthetic method lost them. (2) japicmp overlooks some changed
  generics: a type variable replaced by another, a nested type argument, and the type arguments of
  supertypes and additional bounds. The gate compares the generic signatures itself. (3) The first rehearsal of the freeze on the real engine
  succeeded and the comparison after it failed on a package that holds no listed type. A switch that is off until a
  release has to be rehearsed on real input before that release.
