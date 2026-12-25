package io.sirix.service.validtime;

import io.brackit.query.atomic.QNm;
import io.sirix.access.XmlValidTimePath;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * One operation of a patch for XML records (VTP-203).
 *
 * @param number the place of the operation in its patch, from 1, for messages
 * @param path the path as the caller wrote it, for messages
 * @param steps the steps of the path, at least one; only the last one can be an attribute
 * @param value the operand, absent for {@link PatchKind#REMOVE} only
 */
record XmlPatchOperation(int number, PatchKind kind, String path, List<XmlValidTimePath> steps,
    @Nullable String value) {

  /** Whether the path leads to a bound, or through it. */
  boolean names(final XmlValidTimePath bound) {
    return steps.getFirst().equals(bound);
  }

  /**
   * Applies the operation to one record and moves the cursor.
   *
   * @throws ValidTimeSplitException with {@code VTP0007} if it does not apply; the operation has then
   *         changed nothing
   */
  void applyTo(final XmlNodeTrx wtx, final long recordKey) {
    wtx.moveTo(recordKey);
    final int last = steps.size() - 1;
    for (int step = 0; step < last; step++) {
      if (!moveTo(wtx, steps.get(step), recordKey)) {
        throw refused(recordKey, "there is no " + text(steps.get(step)));
      }
    }
    final XmlValidTimePath step = steps.get(last);
    if (moveTo(wtx, step, recordKey)) {
      applyToNode(wtx, step, recordKey);
    } else if (kind == PatchKind.ADD) {
      final long parent = wtx.getNodeKey();
      final QNm name = XmlNames.nameInScope(wtx, parent, step);
      if (name == null) {
        throw refused(recordKey, "no prefix for the namespace of " + text(step) + " is in scope");
      }
      XmlNames.add(wtx, parent, step, name, operand());
    } else {
      throw refused(recordKey, "there is no " + text(step));
    }
  }

  private void applyToNode(final XmlNodeTrx wtx, final XmlValidTimePath step, final long recordKey) {
    if (kind == PatchKind.REMOVE) {
      wtx.remove();
      return;
    }
    final String stored = step.attribute()
        ? wtx.getValue()
        : XmlNames.text(wtx);
    if (stored == null) {
      throw refused(recordKey, "the element has children other than one text");
    }
    // Writes nothing if the node already has this very value, so that no change is reported.
    if (!stored.equals(operand())) {
      if (kind == PatchKind.TEST) {
        throw refused(recordKey, "the value is another one");
      }
      if (step.attribute()) {
        wtx.setValue(operand());
      } else {
        XmlNames.setText(wtx, operand());
      }
    }
  }

  /**
   * Moves from an element to its only attribute or child element of that name.
   *
   * @return {@code false}, with the cursor still on the element, if there is none
   */
  private boolean moveTo(final XmlNodeReadOnlyTrx rtx, final XmlValidTimePath step, final long recordKey) {
    if (step.attribute()) {
      return XmlNames.moveToAttribute(rtx, step);
    }
    final long parent = rtx.getNodeKey();
    long child = parent;
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
      if (rtx.isElement() && XmlNames.isNamed(rtx, step)) {
        if (child != parent) {
          throw refused(recordKey, "there is more than one " + text(step));
        }
        child = rtx.getNodeKey();
      }
    }
    rtx.moveTo(child);
    return child != parent;
  }

  /** A step as a path spells it. */
  static String text(final XmlValidTimePath step) {
    return (step.attribute()
        ? "@"
        : "")
        + (step.namespaceUri().isEmpty()
            ? ""
            : "Q{" + step.namespaceUri() + "}")
        + step.localName();
  }

  private String operand() {
    return Objects.requireNonNull(value);
  }

  private ValidTimeSplitException refused(final long recordKey, final String reason) {
    return ValidTimeSplitPatch.refused(number, kind, path, recordKey, reason);
  }
}
