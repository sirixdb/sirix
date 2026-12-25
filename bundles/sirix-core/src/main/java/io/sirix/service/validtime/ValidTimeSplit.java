package io.sirix.service.validtime;

import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.validtime.ValidTimeSplitResult.AffectedRecord;
import io.sirix.service.validtime.ValidTimeSplitResult.Operation;
import io.sirix.service.validtime.ValidTimeSplitResult.Piece;
import io.sirix.service.validtime.ValidTimeSplitResult.Role;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Changes or deletes records for a part of their valid time and keeps the rest of their validity as
 * it was: {@code UPDATE ... FOR PORTION OF} and {@code DELETE ... FOR PORTION OF} of SQL
 * (spec/VTP-valid-time-split.md).
 *
 * <p>
 * One call splits all named records on the caller's writer, so that they become visible together in
 * one revision. It does not commit, roll back or close the writer. A record outside the portion is
 * not touched.
 *
 * <pre>{@code
 * var march = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
 * var patch = ValidTimeSplitPatch.forJson("[{\"op\": \"replace\", \"path\": \"/city\", \"value\": \"Munich\"}]");
 * var result = ValidTimeSplit.update(wtx, nodeKeys, 0, nodeKeys.length, march, patch);
 * wtx.commit();
 * }</pre>
 *
 * <p>
 * A record is an object in an array, or an XML element inside another element.
 *
 * <p>
 * A {@link ValidTimeSplitException} with a code other than {@code VTP0007} means that nothing was
 * changed and that the writer can be used again. After {@code VTP0007} or any other failure once
 * the change has begun the writer refuses to commit, and has to be rolled back. A caller that wants
 * to know that the records are still as it read them runs {@link JsonNodeTrx#checkPrecondition} for
 * each of them before the call.
 */
public final class ValidTimeSplit {

  private ValidTimeSplit() {}

  /**
   * Gives the records the patched content during {@code portion}. Each affected record keeps its node
   * key on the changed piece; what it said before and after the portion becomes a new record on
   * either side of it.
   *
   * @param wtx a writer without a pending change
   * @param nodeKeys holds the node keys of the records from {@code offset} on, in any order; one that
   *        occurs twice counts once
   * @param patch the change by {@link ValidTimeSplitPatch#forJson}, compiled once and usable for many
   *        calls
   * @throws ValidTimeSplitException if the split is refused; the class comment says what that means
   * @throws IllegalArgumentException if a node key does not exist
   */
  public static ValidTimeSplitResult update(final JsonNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion, final ValidTimeSplitPatch patch) {
    return split(wtx, nodeKeys, offset, length, portion, Objects.requireNonNull(patch, "patch"));
  }

  /**
   * Ends the validity of the records during {@code portion}. Each affected record is removed; what it
   * said before and after the portion becomes a new record in its place.
   *
   * @param wtx a writer without a pending change
   * @param nodeKeys holds the node keys of the records from {@code offset} on, in any order; one that
   *        occurs twice counts once
   * @throws ValidTimeSplitException if the split is refused; the class comment says what that means
   * @throws IllegalArgumentException if a node key does not exist
   */
  public static ValidTimeSplitResult delete(final JsonNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion) {
    return split(wtx, nodeKeys, offset, length, portion, null);
  }

  /**
   * As {@link #update(JsonNodeTrx, long[], int, int, ValidTimeRange, ValidTimeSplitPatch)} for XML
   * elements.
   *
   * @param patch a patch of {@link ValidTimeSplitPatch#forXml}
   */
  public static ValidTimeSplitResult update(final XmlNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion, final ValidTimeSplitPatch patch) {
    return split(wtx, nodeKeys, offset, length, portion, Objects.requireNonNull(patch, "patch"));
  }

  /** As {@link #delete(JsonNodeTrx, long[], int, int, ValidTimeRange)} for XML elements. */
  public static ValidTimeSplitResult delete(final XmlNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion) {
    return split(wtx, nodeKeys, offset, length, portion, null);
  }

  /** Makes the adapter of a data model, which refuses a configuration that it cannot use. */
  private interface Adapter<W extends InternalNodeTrx<?> & NodeCursor> {
    ValidTimeRecords<W, ?> adapt(W writer, @Nullable ValidTimeConfig config);
  }

  private static ValidTimeSplitResult split(final JsonNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    final long[] selected = selection(wtx, nodeKeys, offset, length, portion);
    if (!(wtx instanceof final InternalJsonNodeTrx writer)) {
      throw notOfASession(wtx);
    }
    final ValidTimeConfig config = writer.getResourceSession().getResourceConfig().getValidTimeConfig();
    if (patch != null) {
      requireModel(patch, true);
      if (config != null) {
        patch.refuseBounds(ValidTimeConfig.toSlashSeparatedPath(config.getValidFromPath()),
            ValidTimeConfig.toSlashSeparatedPath(config.getValidToPath()));
      }
    }
    return split(writer, config, JsonValidTimeRecords::new, selected, portion, patch);
  }

  private static ValidTimeSplitResult split(final XmlNodeTrx wtx, final long[] nodeKeys, final int offset,
      final int length, final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    final long[] selected = selection(wtx, nodeKeys, offset, length, portion);
    if (!(wtx instanceof final InternalXmlNodeTrx writer)) {
      throw notOfASession(wtx);
    }
    final ValidTimeConfig config = writer.getResourceSession().getResourceConfig().getValidTimeConfig();
    if (patch != null) {
      requireModel(patch, false);
      final XmlValidTimePaths bounds = config == null
          ? null
          : config.getXmlValidTimePaths();
      if (bounds != null) {
        patch.refuseBounds(bounds);
      }
    }
    return split(writer, config, XmlValidTimeRecords::new, selected, portion, patch);
  }

  private static void requireModel(final ValidTimeSplitPatch patch, final boolean isJson) {
    if (patch.isForJson() != isJson) {
      throw new IllegalArgumentException(isJson
          ? "The patch was compiled for XML records, and the records are JSON"
          : "The patch was compiled for JSON records, and the records are XML");
    }
  }

  private static IllegalArgumentException notOfASession(final NodeTrx wtx) {
    return new IllegalArgumentException("The writer was not opened by a resource session: " + wtx);
  }

  private static <W extends InternalNodeTrx<?> & NodeCursor> ValidTimeSplitResult split(final W writer,
      final @Nullable ValidTimeConfig config, final Adapter<W> adapter, final long[] selected,
      final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    writer.beginAtomicOperation();
    try {
      return splitInScope(writer, config, adapter, selected, portion, patch);
    } finally {
      writer.endAtomicOperation();
    }
  }

  /** Checks the arguments and gives the node keys in ascending order, each once. */
  private static long[] selection(final NodeTrx wtx, final long[] nodeKeys, final int offset, final int length,
      final ValidTimeRange portion) {
    Objects.requireNonNull(wtx, "wtx");
    Objects.requireNonNull(portion, "portion");
    Objects.checkFromIndexSize(offset, length, Objects.requireNonNull(nodeKeys, "nodeKeys").length);
    final long[] sorted = Arrays.copyOfRange(nodeKeys, offset, offset + length);
    Arrays.sort(sorted);
    int size = 0;
    for (final long nodeKey : sorted) {
      if (size == 0 || sorted[size - 1] != nodeKey) {
        sorted[size++] = nodeKey;
      }
    }
    return Arrays.copyOf(sorted, size);
  }

  private static <W extends InternalNodeTrx<?> & NodeCursor> ValidTimeSplitResult splitInScope(final W writer,
      final @Nullable ValidTimeConfig config, final Adapter<W> adapter, final long[] selected,
      final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    if (writer.hasPendingChanges()) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0008,
          "the writer has changes that are not committed; a split needs a revision of its own");
    }
    final long cursor = writer.getNodeKey();
    try {
      final int baseRevision = writer.getRevisionNumber() - 1;
      // Everything that can be refused is refused here, before the first change.
      ValidTimeRecords.requireNodes(writer, selected);
      final ValidTimeRecords<W, ?> records = adapter.adapt(writer, config);
      records.requireRecords(selected);
      final StoredValidity validity = new StoredValidity();
      final ValidTimeSplitPlanner.Plan plan = new ValidTimeSplitPlanner.Plan();
      final long[] affected = new long[selected.length];
      int size = 0;
      for (final long record : selected) {
        records.read(record, validity);
        ValidTimeSplitPlanner.plan(validity.hasStart(), validity.start(), validity.hasEnd(), validity.end(), portion,
            plan);
        if (plan.isAffected()) {
          // Each piece but the original has an edge of the portion, and so has the original beside one.
          records.requireWritable(record,
              !validity.hasStart() && (plan.hasTrailing() || plan.hasLeading() && patch != null),
              !validity.hasEnd() && (plan.hasLeading() || plan.hasTrailing() && patch != null));
          affected[size++] = record;
        }
      }
      final List<AffectedRecord> results = new ArrayList<>(size);
      if (size > 0) {
        changeAll(records, baseRevision, affected, size, portion, patch, results);
      }
      return new ValidTimeSplitResult(patch == null
          ? Operation.DELETE
          : Operation.UPDATE, baseRevision,
          size == 0
              ? baseRevision
              : writer.getRevisionNumber(),
          false, selected.length, results);
    } finally {
      if (!writer.moveTo(cursor)) {
        writer.moveToDocumentRoot();
      }
    }
  }

  /** Changes all affected records, or leaves the writer rollback-only. */
  // An Error must not leave a half-split record that could be committed either.
  @SuppressWarnings("java:S1181")
  private static <R extends NodeReadOnlyTrx> void changeAll(final ValidTimeRecords<?, R> records,
      final int baseRevision, final long[] affected, final int size, final ValidTimeRange portion,
      final @Nullable ValidTimeSplitPatch patch, final List<AffectedRecord> results) {
    try (R base = records.openBase(baseRevision)) {
      final StoredValidity validity = new StoredValidity();
      final ValidTimeSplitPlanner.Plan plan = new ValidTimeSplitPlanner.Plan();
      for (int index = 0; index < size; index++) {
        final long record = affected[index];
        records.read(record, validity);
        ValidTimeSplitPlanner.plan(validity.hasStart(), validity.start(), validity.hasEnd(), validity.end(), portion,
            plan);
        results.add(change(records, base, record, validity, plan, patch));
      }
    } catch (final RuntimeException | Error failure) {
      records.wtx.markRollbackOnly(failure);
      throw failure;
    }
  }

  /**
   * Copies the content before it is patched or removed, so that every copy says what the record said.
   */
  private static <R extends NodeReadOnlyTrx> AffectedRecord change(final ValidTimeRecords<?, R> records, final R base,
      final long record, final StoredValidity validity, final ValidTimeSplitPlanner.Plan plan,
      final @Nullable ValidTimeSplitPatch patch) {
    final ValidTimeRange overlap = ValidTimeRange.ofBounds(plan.hasStart(), plan.start(), plan.hasEnd(), plan.end());
    final List<Piece> pieces = new ArrayList<>(3);
    if (plan.hasLeading()) {
      final long leading = records.copyBefore(base, record);
      records.setEnd(leading, plan.start());
      pieces.add(new Piece(Role.LEADING, leading,
          ValidTimeRange.ofBounds(validity.hasStart(), validity.start(), true, plan.start())));
    }
    if (patch != null) {
      pieces.add(new Piece(Role.CHANGED, record, overlap));
    }
    if (plan.hasTrailing()) {
      final long trailing = records.copyAfter(base, record);
      records.setStart(trailing, plan.end());
      pieces.add(new Piece(Role.TRAILING, trailing,
          ValidTimeRange.ofBounds(true, plan.end(), validity.hasEnd(), validity.end())));
    }
    if (patch == null) {
      records.remove(record);
    } else {
      // The patch first, so that a bound the record did not have becomes its last member.
      records.patch(record, patch);
      if (plan.hasLeading()) {
        records.setStart(record, plan.start());
      }
      if (plan.hasTrailing()) {
        records.setEnd(record, plan.end());
      }
    }
    return new AffectedRecord(record,
        ValidTimeRange.ofBounds(validity.hasStart(), validity.start(), validity.hasEnd(), validity.end()), overlap,
        pieces);
  }
}
