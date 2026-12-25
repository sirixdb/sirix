package io.sirix.service.validtime;

import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

/**
 * The records of one resource as the batch service sees them: which nodes are records, where their
 * bounds are, and how a piece is made. All methods move the cursor of the writer.
 *
 * @param <W> the writer
 * @param <R> a reader of the same data model
 */
abstract class ValidTimeRecords<W extends InternalNodeTrx<?> & NodeCursor, R extends NodeReadOnlyTrx> {
  final W wtx;

  ValidTimeRecords(final W wtx) {
    this.wtx = wtx;
  }

  /** @throws IllegalArgumentException if a node does not exist, naming the lowest such node key */
  static void requireNodes(final NodeReadOnlyTrx rtx, final long[] selected) {
    for (final long nodeKey : selected) {
      if (!rtx.moveTo(nodeKey)) {
        throw new IllegalArgumentException("There is no node with node key " + nodeKey);
      }
    }
  }

  /**
   * Checks that every selected node is a record and that none is inside another one.
   *
   * @param selected existing node keys in ascending order, none of them twice
   * @throws ValidTimeSplitException with {@code VTP0004}, naming the lowest node key at fault
   */
  final void requireRecords(final long[] selected) {
    long lowest = Long.MAX_VALUE;
    String reason = "";
    // Records with one parent share their ancestors, so the parent of the record before need not be
    // climbed again.
    long climbedParent = -1;
    for (final long record : selected) {
      wtx.moveTo(record);
      if (!isRecordThenMoveToParent() && record <= lowest) {
        // Also if it is known to contain another one: that it is no record comes first.
        lowest = record;
        reason = " is not " + whatARecordIs();
      }
      if (wtx.getNodeKey() == climbedParent) {
        continue;
      }
      climbedParent = wtx.getNodeKey();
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

  /** Whether the node at the cursor is a record; the cursor is on its parent afterwards. */
  abstract boolean isRecordThenMoveToParent();

  /** For the message about a node that is no record. */
  abstract String whatARecordIs();

  /**
   * Reads the validity of one record.
   *
   * @throws ValidTimeSplitException with {@code VTP0003} if a bound occurs twice, has a form that no
   *         bound can have, or is refused by {@link StoredValidity#read}
   */
  abstract void read(long record, StoredValidity validity);

  /**
   * Checks that bounds which the record does not have can be written to its pieces.
   *
   * @param needsStart whether the record has no start and a piece needs one
   * @param needsEnd the same for the end
   * @throws ValidTimeSplitException with {@code VTP0003} if one cannot
   */
  abstract void requireWritable(long record, boolean needsStart, boolean needsEnd);

  /** Opens a reader of the revision that the writer started from, for the copies. */
  abstract R openBase(int revision);

  /**
   * Copies the record before its first change, as the record before it.
   *
   * @param base a reader of the revision that the writer started from
   * @return the node key of the copy
   */
  abstract long copyBefore(R base, long record);

  /** As {@link #copyBefore}, but as the record after it. */
  abstract long copyAfter(R base, long record);

  abstract void setStart(long record, long micros);

  abstract void setEnd(long record, long micros);

  abstract void patch(long record, ValidTimeSplitPatch patch);

  abstract void remove(long record);

  /** The refusal of a resource without paths that a split can use. */
  static ValidTimeSplitException withoutPaths(final @Nullable String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0005, reason == null
        ? "the resource has no valid-time paths"
        : reason);
  }

  /** The refusal of a record whose bounds are not strict. */
  static ValidTimeSplitException withoutStrictBounds(final long record, final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0003,
        "the record with node key " + record + " " + reason);
  }
}
