package io.sirix.apimanifest;

/** The compatibility tier of a declaration (JAPI-109), weakest first. */
enum Tier {
  INTERNAL, EXPERT, STABLE,
  /** Nobody has classified the declaration yet: an open question and no promise. */
  UNDECIDED;

  /** The spelling of the tier in the tier file and in the manifest. */
  String label() {
    return switch (this) {
      case INTERNAL -> "internal";
      case EXPERT -> "expert";
      case STABLE -> "stable";
      case UNDECIDED -> "undecided";
    };
  }
}
