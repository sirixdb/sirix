package io.sirix.service.json.serialize;

/**
 * Switch for the planned core boundary of the diff-annotated read, following the convention of the
 * REST conformance cases of the same requirements: the cases are authored and compiled, and stay
 * disabled until the boundary lands. Flip this to {@code true} with that change.
 */
final class CoreDiffReadFeature {
  private CoreDiffReadFeature() {
    throw new AssertionError("no instances");
  }

  static boolean implemented() {
    return false;
  }
}
