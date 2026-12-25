package io.sirix.service.validtime;

import org.jspecify.annotations.Nullable;

/** The operations of a patch by the names it uses for them, in lower case. */
enum PatchKind {
  TEST, REPLACE, ADD, REMOVE;

  static @Nullable PatchKind named(final String name) {
    return switch (name) {
      case "test" -> TEST;
      case "replace" -> REPLACE;
      case "add" -> ADD;
      case "remove" -> REMOVE;
      default -> null;
    };
  }
}
