package io.sirix.query.function.jn.temporal;

import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.Indexes;
import io.sirix.index.hot.cache.HOTLookupCache;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.interval.ValidTimeIntervalIndexWriter;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Opt-in half-open point lookup for a root array of disjoint, ascending intervals. Preparation
 * scans the latest committed array once and retains three longs per record. The caller owns the
 * session and opens an independent reader at the desired system time. No cursor, projected value or
 * query result is retained.
 */
public final class PreparedValidTimeLookup {
  private static final IntervalDomain DOMAIN = new IntervalDomain();
  private static final long[] EMPTY = new long[0];

  private record Root(long offset, List<PageFragmentKey> fragments) {
    Root(final PageReference reference) {
      this(reference.getKey(), List.copyOf(reference.getPageFragments()));
    }

    boolean matches(final PageReference reference) {
      return offset == reference.getKey() && fragments.equals(reference.getPageFragments());
    }
  }

  private final JsonResourceSession session;
  private final long arrayKey;
  private final int catalogueRevision;
  private final int preparedRevision;
  private final int index;
  private final Root intervals;
  private final Root membership;
  private final HOTLookupCache cache;
  private final long generation;
  private final long[] starts;
  private final long[] ends;
  private final long[] keys;

  private PreparedValidTimeLookup(final JsonNodeReadOnlyTrx read, final long arrayKey, final int catalogueRevision,
      final int index, final int count, final HOTLookupCache cache) {
    session = read.getResourceSession();
    this.arrayKey = arrayKey;
    this.catalogueRevision = catalogueRevision;
    preparedRevision = read.getRevisionNumber();
    this.index = index;
    this.cache = cache;
    generation = cache.generation();
    final var reader = read.getStorageEngineReader();
    final var page = reader.getValidTimeIndexPage(reader.getActualRevisionRootPage());
    intervals = new Root(page.getIndirectPageReference(index));
    membership = new Root(page.getIndirectPageReference(ValidTimeIntervalIndexFactory.metadataIndex(index)));
    starts = new long[count];
    ends = new long[count];
    keys = new long[count];
  }

  /**
   * Prepare for the latest committed catalogue. Unsupported resources, shapes and arrays larger than
   * the positive caller-supplied limit return empty. No preparation cost on ordinary queries.
   */
  public static Optional<PreparedValidTimeLookup> prepare(final JsonResourceSession session, final int maxRecords) {
    if (maxRecords <= 0) {
      throw new IllegalArgumentException("maxRecords must be positive");
    }
    try (final var read = session.beginNodeReadOnlyTrx()) {
      if (!read.moveToFirstChild() || !read.isArray()) {
        return Optional.empty();
      }
      final long count = read.getChildCount();
      if (count == 0 || count > maxRecords) {
        return Optional.empty();
      }
      final var reader = read.getStorageEngineReader();
      final var buffers = reader.getBufferManager();
      if (buffers == null || !buffers.getHOTLookupCache().isEnabled()) {
        return Optional.empty();
      }
      final JsonIndexController controller = session.getRtxIndexController(read.getRevisionNumber());
      return findPlan(read, controller, buffers.getHOTLookupCache(), (int) count);
    }
  }

  private static Optional<PreparedValidTimeLookup> findPlan(final JsonNodeReadOnlyTrx read,
      final JsonIndexController controller, final HOTLookupCache cache, final int count) {
    final var reader = read.getStorageEngineReader();
    final var indexes = controller.getIndexes();
    if (indexes.catalogueRevision() == Indexes.NO_CATALOGUE_FILE || indexes.differsFromPersisted()) {
      return Optional.empty();
    }
    final long arrayKey = read.getNodeKey();
    for (final var definition : indexes.getIndexDefs()) {
      if (definition.isValidTimeIndex() && ValidTimeIntervalIndexFactory.hasMetadataIndex(definition.getID())
          && controller.isExactValidTimeArray(reader, definition, arrayKey, count)) {
        final var plan =
            new PreparedValidTimeLookup(read, arrayKey, indexes.catalogueRevision(), definition.getID(), count, cache);
        if (plan.intervals.offset != Constants.NULL_ID_LONG && plan.membership.offset != Constants.NULL_ID_LONG
            && plan.load(read)) {
          return Optional.of(plan);
        }
      }
    }
    return Optional.empty();
  }

  private boolean load(final JsonNodeReadOnlyTrx read) {
    final var reader = read.getStorageEngineReader();
    final var cfg = requireNonNull(session.getResourceConfig().getValidTimeConfig());
    // Use the builder's exact lexical, duplicate-field and precision rules with read-only stores.
    final var extractor =
        new ValidTimeIntervalIndexWriter(ValidTimeIntervalIndexFactory.createReaderTree(reader, index, DOMAIN),
            ValidTimeIntervalIndexFactory.createVerificationStore(reader, index),
            ValidTimeIntervalIndexFactory.createMembershipStore(reader, index),
            ValidTimeIntervalIndexFactory.createOrderStore(reader, index), DOMAIN, cfg.getNormalizedValidFromPath(),
            cfg.getNormalizedValidToPath());
    if (!read.moveTo(arrayKey) || !read.moveToFirstChild()) {
      return false;
    }
    int i = 0;
    do {
      if (i == keys.length || !read.isObject()) {
        return false;
      }
      final var bound = extractor.readIntervalAtCursor(read);
      if (!bound.exact() || !bound.present() || bound.lo() >= bound.hi() || (i > 0 && bound.lo() < ends[i - 1])) {
        return false;
      }
      starts[i] = bound.lo();
      ends[i] = bound.hi();
      keys[i] = read.getNodeKey();
      i++;
    } while (read.moveToRightSibling());
    return i == keys.length;
  }

  /**
   * With the selected snapshot's cursor on the root array, return one node key or an empty array for
   * a proven gap. A null result requires ordinary interval evaluation in this snapshot. The cursor
   * does not move. Read any projected values through that same cursor.
   */
  public long @Nullable [] tryKeys(final JsonNodeReadOnlyTrx read, final Instant at) {
    requireNonNull(at);
    final int revision = read.getRevisionNumber();
    // The catalogue loaded at preparation is the newest file at or before preparedRevision.
    // Earlier revisions below its floor and future revisions may use a different index definition.
    if (read.getResourceSession() != session || revision < catalogueRevision || revision > preparedRevision
        || read.getNodeKey() != arrayKey || !read.isArray() || !DOMAIN.isExact(at)
        || !sameIndex(read.getStorageEngineReader())) {
      return null;
    }
    final long point = DOMAIN.point(at);
    final int position = Arrays.binarySearch(starts, point);
    final int i = position >= 0
        ? position
        : -position - 2;
    return i >= 0 && point < ends[i]
        ? new long[] {keys[i]}
        : EMPTY;
  }

  private boolean sameIndex(final StorageEngineReader reader) {
    // Rollback can reuse disk offsets. Only a live generation of the original cache proves identity.
    if (reader instanceof StorageEngineWriter || reader.hasTrxIntentLog()
        || reader.getBufferManager().getHOTLookupCache() != cache || cache.generation() != generation) {
      return false;
    }
    final var page = reader.getValidTimeIndexPage(reader.getActualRevisionRootPage());
    return intervals.matches(page.getIndirectPageReference(index))
        && membership.matches(page.getIndirectPageReference(ValidTimeIntervalIndexFactory.metadataIndex(index)));
  }
}
