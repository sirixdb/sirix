package io.sirix.service.validtime;

import io.sirix.api.json.JsonNodeReadOnlyTrx;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** The name of a JSON member, compared with stored names without allocating. */
final class MemberName {
  private final String text;
  private final byte[] utf8;

  MemberName(final String text) {
    this.text = text;
    this.utf8 = text.getBytes(StandardCharsets.UTF_8);
  }

  /** Whether the node at the cursor is a member of this name. */
  boolean isAt(final JsonNodeReadOnlyTrx rtx) {
    return Arrays.equals(utf8, rtx.getNameBytes());
  }

  @Override
  public String toString() {
    return text;
  }
}
