package io.sirix.service.validtime;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * One operation of a patch for JSON records (VTP-203).
 *
 * @param number the place of the operation in its patch, from 1, for messages
 * @param path the JSON Pointer as the caller wrote it, for messages
 * @param steps the member names of the path, at least one
 * @param value the operand, absent for {@link Kind#REMOVE} only
 */
record JsonPatchOperation(int number, Kind kind, String path, List<MemberName> steps, @Nullable JsonPatchValue value) {

  /** The operations by the names the patch uses for them, in lower case. */
  enum Kind {
    TEST, REPLACE, ADD, REMOVE;

    static @Nullable Kind named(final String name) {
      return switch (name) {
        case "test" -> TEST;
        case "replace" -> REPLACE;
        case "add" -> ADD;
        case "remove" -> REMOVE;
        default -> null;
      };
    }
  }

  /** Whether the path leads to a bound, or through it. */
  boolean names(final String bound) {
    return steps.getFirst().toString().equals(bound);
  }

  /**
   * Applies the operation to one record and moves the cursor.
   *
   * @throws ValidTimeSplitException with {@code VTP0007} if it does not apply; the operation has then
   *         changed nothing
   */
  void applyTo(final JsonNodeTrx wtx, final long recordKey) {
    wtx.moveTo(recordKey);
    final int last = steps.size() - 1;
    for (int step = 0; step < last; step++) {
      if (!moveToMember(wtx, steps.get(step), recordKey)) {
        throw refused(recordKey, "there is no member \"" + steps.get(step) + "\"");
      }
    }
    final MemberName name = steps.get(last);
    if (moveToMember(wtx, name, recordKey)) {
      applyToMember(wtx, recordKey);
    } else if (kind == Kind.ADD) {
      final JsonPatchValue added = operand();
      wtx.insertObjectRecordAsLastChild(name.toString(), added.asMember());
      added.writeContent(wtx);
    } else {
      throw refused(recordKey, "there is no member \"" + name + "\"");
    }
  }

  private void applyToMember(final JsonNodeTrx wtx, final long recordKey) {
    switch (kind) {
      case REMOVE -> wtx.remove();
      case TEST -> {
        if (!operand().matches(wtx, false)) {
          throw refused(recordKey, "the value is another one");
        }
      }
      case REPLACE, ADD -> replaceMember(wtx, operand());
    }
  }

  /** Writes nothing if the member already has this very value, so that no change is reported. */
  private static void replaceMember(final JsonNodeTrx wtx, final JsonPatchValue replacement) {
    final long member = wtx.getNodeKey();
    if (!replacement.matches(wtx, true)) {
      wtx.moveTo(member);
      wtx.replaceObjectRecordValue(replacement.asMember());
      replacement.writeContent(wtx);
    }
  }

  /**
   * Moves from an object to its only member of that name.
   *
   * @return {@code false}, with the cursor still on the object, if there is none
   */
  private boolean moveToMember(final JsonNodeReadOnlyTrx rtx, final MemberName name, final long recordKey) {
    if (!rtx.isObject()) {
      throw refused(recordKey, "the parent of \"" + name + "\" is not an object");
    }
    final long object = rtx.getNodeKey();
    long member = object;
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
      if (name.isAt(rtx)) {
        if (member != object) {
          throw refused(recordKey, "the member \"" + name + "\" occurs more than once");
        }
        member = rtx.getNodeKey();
      }
    }
    rtx.moveTo(member);
    return member != object;
  }

  private JsonPatchValue operand() {
    return Objects.requireNonNull(value);
  }

  private ValidTimeSplitException refused(final long recordKey, final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0007,
        "operation " + number + " of the patch (" + kind.name().toLowerCase(Locale.ROOT) + " " + path
            + ") does not apply to the record with node key " + recordKey + ": " + reason);
  }
}
