package io.sirix.page.pax;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.axis.temporal.RevertLineage;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.settings.Constants;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/**
 * Thread-confined document integer reads under a caller-owned read-only pin. The ordinary
 * constructor supports arbitrary revision histories, including deletion and replacement. No cursor,
 * page guard or transaction is retained beyond the supplied pin.
 */
public final class PreparedLongReader {
  private static final int[] UNAVAILABLE = new int[0];
  private final StorageEngineReader pin;
  private final InternalResourceSession<?, ?> session;
  private final DocumentLongColumn column = new DocumentLongColumn();
  private final long[] keys;
  private final int[][] changes;
  private final long[][] values;
  private final long[][] present;
  private final int nameKey;
  private final long pathKey;
  private final long budget;
  private long bytes;
  private boolean available;
  private long value;

  /** Use only the requested revision. */
  public PreparedLongReader(final StorageEngineReader pin) {
    this(pin, -1, -1, 0, new long[0]);
  }

  /**
   * Opt in to reuse for permanent integer members of one name and path in a fixed snapshot. The
   * caller must guarantee persistent node identities, value-only edits and complete change lists for
   * the bound keys. Use the ordinary constructor for changing membership or arbitrary histories.
   * Unbound keys, absent histories and histories outside the primitive payload budget use exact
   * reads. The budget covers change revisions, long values and occupancy masks. Key metadata and one
   * page of thread-local scratch are separate. No revision scan runs at construction.
   */
  public static PreparedLongReader forPersistentMembers(final StorageEngineReader pin, final int nameKey,
      final long pathKey, final long historyBudgetBytes, final long... nodeKeys) {
    return new PreparedLongReader(pin, nameKey, pathKey, historyBudgetBytes, nodeKeys.clone());
  }

  private PreparedLongReader(final StorageEngineReader pin, final int nameKey, final long pathKey, final long budget,
      final long[] keys) {
    if (pin instanceof StorageEngineWriter || pin.hasTrxIntentLog() || budget < 0) {
      throw new IllegalArgumentException("Expected a read-only pin and a nonnegative history budget");
    }
    this.pin = pin;
    session = (InternalResourceSession<?, ?>) pin.getResourceSession();
    this.nameKey = nameKey;
    this.pathKey = pathKey;
    this.budget = budget;
    this.keys = keys;
    Arrays.sort(keys);
    long previous = -1;
    for (final long key : keys) {
      if (key <= previous) {
        throw new IllegalArgumentException("Node keys must be distinct and nonnegative");
      }
      previous = key;
    }
    changes = new int[keys.length][];
    values = new long[keys.length][];
    present = new long[keys.length][];
  }

  /** Read an integer or long. Missing or nonintegral nodes return false. */
  public boolean tryRead(final long nodeKey, final int revision) {
    available = false;
    if (pin.isClosed()) {
      throw new IllegalStateException("Closed read pin");
    }
    if (nodeKey < 0 || revision > pin.getRevisionNumber()) {
      throw new IllegalArgumentException("Invalid document key or revision beyond the pin");
    }
    session.assertAccess(revision);
    final int field = Arrays.binarySearch(keys, nodeKey);
    available = field >= 0 && budget > 0 && tryHistory(field, revision);
    if (!available) {
      available = exact(nodeKey, revision);
    }
    return available;
  }

  private boolean tryHistory(final int field, final int revision) {
    if (changes[field] == null) {
      bindPage(field);
    }
    final int index = floor(field, revision);
    if (index < 0) {
      return false;
    }
    final int changed = changes[field][index];
    try {
      session.assertAccess(changed);
      if (!contains(field, index)) {
        fill(keys[field], changed);
        if (!contains(field, index)) {
          return false;
        }
      }
      value = values[field][index];
      return true;
    } catch (final SirixRevisionPrunedException _) {
      // A retained snapshot can still contain a value whose change revision is gone.
      return false;
    }
  }

  private void bindPage(final int field) {
    final long base = keys[field] & -((long) Constants.NDP_NODE_COUNT);
    // VER-207: after a revert the stored entries are completed; one lineage serves every key of
    // the page. Without a revert, or without a stored history to complete, there is none and
    // nothing is allocated for it.
    final RevertLineage lineage = session.storesNodeHistory()
        ? RevertLineage.of(pin)
        : null;
    try {
      for (int i = lowerBound(base); i < keys.length && keys[i] - base < Constants.NDP_NODE_COUNT; i++) {
        if (changes[i] == null && !bindHistory(i, lineage)) {
          // This node needs a revision that is gone and is read exactly. A node created after the
          // revert needs none; the lineage refuses the others without asking for the revision again.
          changes[i] = UNAVAILABLE;
        }
      }
    } finally {
      if (lineage != null) {
        lineage.close();
      }
    }
  }

  /** Bind the history of one key; {@code false} when a revision it needs was pruned. */
  private boolean bindHistory(final int i, final @Nullable RevertLineage lineage) {
    final int[] history;
    try {
      history = RecordRevisionsLookup.revisionsFor(pin, lineage, keys[i]);
    } catch (final SirixRevisionPrunedException _) {
      return false;
    }
    if (history == null) {
      changes[i] = UNAVAILABLE;
      return true;
    }
    final int words = (history.length + 63) >>> 6;
    final long payload = (long) history.length * (Integer.BYTES + Long.BYTES) + (long) words * Long.BYTES;
    if (payload <= budget - bytes) {
      changes[i] = history.clone();
      values[i] = new long[history.length];
      present[i] = new long[words];
      bytes += payload;
    } else {
      changes[i] = UNAVAILABLE;
    }
    return true;
  }

  private int lowerBound(final long base) {
    final int position = Arrays.binarySearch(keys, base);
    return position < 0
        ? ~position
        : position;
  }

  private int floor(final int field, final int revision) {
    final int position = Arrays.binarySearch(changes[field], revision);
    return position < 0
        ? ~position - 1
        : position;
  }

  private boolean contains(final int field, final int index) {
    return (present[field][index >>> 6] & (1L << index)) != 0;
  }

  private void fill(final long key, final int revision) {
    final long page = pin.pageKey(key, IndexType.DOCUMENT);
    if (!column.read(pin, revision, page, nameKey, pathKey)) {
      return;
    }
    final long base = page << Constants.NDP_NODE_COUNT_EXPONENT;
    int field = lowerBound(base);
    for (int i = 0; i < column.size(); i++) {
      final long target = base + column.slot(i);
      while (field < keys.length && keys[field] < target) {
        field++;
      }
      if (field < keys.length && keys[field] == target && changes[field] != null) {
        final int index = floor(field, revision);
        if (index >= 0) {
          values[field][index] = column.value(i);
          present[field][index >>> 6] |= 1L << index;
        }
      }
    }
  }

  private boolean exact(final long key, final int revision) {
    if (column.read(pin, revision, pin.pageKey(key, IndexType.DOCUMENT))) {
      final int slot = StorageEngineReader.recordPageOffset(key);
      for (int i = 0; i < column.size(); i++) {
        if (column.slot(i) == slot) {
          value = column.value(i);
          return true;
        }
      }
    }
    if (revision == pin.getRevisionNumber()) {
      return readInteger(pin.getRecord(key, IndexType.DOCUMENT, -1));
    }
    try (var reader = session.beginStorageEngineReader(revision)) {
      return readInteger(reader.getRecord(key, IndexType.DOCUMENT, -1));
    }
  }

  private boolean readInteger(final @Nullable DataRecord data) {
    if (data instanceof NumericValueNode numeric) {
      final Number number = numeric.getValue();
      if (number instanceof Integer || number instanceof Long) {
        value = number.longValue();
        return true;
      }
    }
    return false;
  }

  public long value() {
    if (!available) {
      throw new IllegalStateException("No successful read");
    }
    return value;
  }

  public long historyBytes() {
    return bytes;
  }

  /** Drop decoded values while retaining the change lists for this pin. */
  public void clearValues() {
    available = false;
    for (final long[] mask : present) {
      if (mask != null) {
        Arrays.fill(mask, 0);
      }
    }
  }
}
