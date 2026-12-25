package io.sirix.service.validtime;

import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

/**
 * The records of one JSON resource as the batch service sees them: which nodes are records, where
 * their bounds are, and how a piece is made. All methods move the cursor of the writer.
 */
final class JsonValidTimeRecords {
  private final InternalJsonNodeTrx wtx;
  private final MemberName validFrom;
  private final MemberName validTo;

  /**
   * @throws ValidTimeSplitException with {@code VTP0005} if a bound is not a direct member of a
   *         record
   */
  JsonValidTimeRecords(final InternalJsonNodeTrx wtx, final @Nullable ValidTimeConfig config) {
    if (config == null) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0005, "the resource has no valid-time paths");
    }
    this.wtx = wtx;
    validFrom = directMember(config.getValidFromPath());
    validTo = directMember(config.getValidToPath());
  }

  private static MemberName directMember(final String path) {
    final String steps = ValidTimeConfig.toSlashSeparatedPath(path);
    if (steps.isEmpty() || steps.contains("/")) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0005,
          "the valid-time path " + path + " of the resource is not a direct member of a record");
    }
    return new MemberName(steps);
  }

  /** @throws IllegalArgumentException if a node does not exist, naming the lowest such node key */
  static void requireNodes(final JsonNodeReadOnlyTrx rtx, final long[] selected) {
    for (final long nodeKey : selected) {
      if (!rtx.moveTo(nodeKey)) {
        throw new IllegalArgumentException("There is no node with node key " + nodeKey);
      }
    }
  }

  /**
   * Checks that every selected node is an object in an array and that none is inside another one.
   *
   * @param selected existing node keys in ascending order, none of them twice
   * @throws ValidTimeSplitException with {@code VTP0004}, naming the lowest node key at fault
   */
  void requireRecords(final long[] selected) {
    long lowest = Long.MAX_VALUE;
    String reason = "";
    // Records of one array share their ancestors, so the array of the record before need not be climbed
    // again.
    long climbedArray = -1;
    for (final long record : selected) {
      wtx.moveTo(record);
      final boolean isObject = wtx.getKind() == NodeKind.OBJECT;
      wtx.moveToParent();
      if ((!isObject || !wtx.isArray()) && record <= lowest) {
        // Also if it is known to contain another one: that it is no record comes first.
        lowest = record;
        reason = " is not an object in an array";
      }
      if (wtx.getNodeKey() == climbedArray) {
        continue;
      }
      climbedArray = wtx.getNodeKey();
      do {
        final long ancestor = wtx.getNodeKey();
        if (ancestor < lowest && Arrays.binarySearch(selected, ancestor) >= 0) {
          lowest = ancestor;
          reason = " contains the selected node with the node key " + record;
        }
      } while (wtx.moveToParent());
    }
    if (lowest != Long.MAX_VALUE) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0004, "the node with node key " + lowest + reason);
    }
  }

  /**
   * Reads the validity of one record.
   *
   * @throws ValidTimeSplitException with {@code VTP0003} if a bound occurs twice, is neither a string
   *         nor null, or is refused by {@link StoredValidity#read}
   */
  void read(final long record, final StoredValidity validity) {
    String from = null;
    String to = null;
    boolean hasFrom = false;
    boolean hasTo = false;
    wtx.moveTo(record);
    for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
      if (validFrom.isAt(wtx)) {
        from = bound(record, validFrom, hasFrom);
        hasFrom = true;
      } else if (validTo.isAt(wtx)) {
        to = bound(record, validTo, hasTo);
        hasTo = true;
      }
    }
    validity.read(record, from, to);
  }

  private @Nullable String bound(final long record, final MemberName name, final boolean isRepeated) {
    if (isRepeated) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0003,
          "the record with node key " + record + " has more than one " + name);
    }
    if (wtx.isNullValue()) {
      return null;
    }
    if (!wtx.isStringValue()) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0003,
          "the record with node key " + record + " has a " + name + " that is neither a string nor null");
    }
    return wtx.getValue();
  }

  /**
   * Copies the record before its first change, as the record before it.
   *
   * @param base a reader of the revision that the writer started from
   * @return the node key of the copy
   */
  long copyBefore(final JsonNodeReadOnlyTrx base, final long record) {
    base.moveTo(record);
    wtx.moveTo(record);
    return wtx.copySubtreeAsLeftSibling(base).getNodeKey();
  }

  /** As {@link #copyBefore}, but as the record after it. */
  long copyAfter(final JsonNodeReadOnlyTrx base, final long record) {
    base.moveTo(record);
    wtx.moveTo(record);
    return wtx.copySubtreeAsRightSibling(base).getNodeKey();
  }

  void setStart(final long record, final long micros) {
    setBound(record, validFrom, micros);
  }

  void setEnd(final long record, final long micros) {
    setBound(record, validTo, micros);
  }

  private void setBound(final long record, final MemberName name, final long micros) {
    final String text = ValidTimeBounds.format(micros);
    wtx.moveTo(record);
    for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
      if (name.isAt(wtx)) {
        wtx.replaceObjectRecordValue(new StringValue(text));
        return;
      }
    }
    wtx.moveTo(record);
    wtx.insertObjectRecordAsLastChild(name.toString(), new StringValue(text));
  }

  void patch(final long record, final ValidTimeSplitPatch patch) {
    patch.applyTo(wtx, record);
  }

  void remove(final long record) {
    wtx.moveTo(record);
    wtx.remove();
  }
}
