package io.sirix.service.json.serialize;

/**
 * Enables the spec-derived conformance cases now that the public core diff-read boundary is
 * available.
 */
final class CoreDiffReadFeature {
  private CoreDiffReadFeature() {
    throw new AssertionError("no instances");
  }

  static boolean implemented() {
    return true;
  }
}
