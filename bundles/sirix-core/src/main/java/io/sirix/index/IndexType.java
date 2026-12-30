package io.sirix.index;

import io.sirix.page.FormatReservations;

/**
 * The index type.
 *
 * @author Johannes Lichtenberger
 */
public enum IndexType {
  /**
   * Revision index.
   */
  REVISIONS((byte) 0),

  /**
   * Document index.
   */
  DOCUMENT((byte) 1),

  /**
   * Indexes records to all revisions, where the record has been inserted, modified or deleted. ID 2
   * is retired (FMT-224).
   */
  RECORD_TO_REVISIONS((byte) 3),

  /**
   * Indexes the path summary.
   */
  PATH_SUMMARY((byte) 4),

  /**
   * Path index.
   */
  PATH((byte) 5),

  /**
   * Content and structure index.
   */
  CAS((byte) 6),

  /**
   * Name index.
   */
  NAME((byte) 7),

  /**
   * DeweyIDs to record-IDs.
   */
  DEWEYID_TO_RECORDID((byte) 8),

  /**
   * Vector index for nearest-neighbor search on embeddings.
   */
  VECTOR((byte) 9),

  /**
   * Projection index — user-declared covering index over a declared root path and a list of sub-field
   * paths. Stored as a HOT sub-tree whose leaf pages are column-chunked: each leaf holds N contiguous
   * record projections as parallel arrays (one per declared field plus a {@code recordKey} column),
   * enabling SIMD-friendly multi-field filter scans without the OBJECT_KEY indirection that the
   * generic predicate-count path pays. Created / dropped at any revision via the same index-lifecycle
   * machinery used by CAS, PATH, and NAME indexes; participates in the standard CoW-versioned HOT
   * chain so old revisions remain readable.
   */
  PROJECTION((byte) 10),

  /**
   * Valid-time (bitemporal) interval index. Realises a persistent Relational-Interval-Tree
   * (Kriegel/Pötke/Seidl) on a HOT sub-tree for output-sensitive stabbing queries ("which records'
   * valid-time interval contains instant x?"). Each indexed record OBJECT contributes one
   * {@code [validFrom, validTo]} interval, registered at its fork node into one ordered HOT map keyed
   * by a composite {@code [store-discriminator:1][forkNode:8][endpoint:8]} so a fixed-fork endpoint
   * sub-range is one contiguous range scan. Created / dropped at any revision via the same
   * index-lifecycle machinery used by CAS, PATH, and NAME indexes; participates in the standard
   * CoW-versioned HOT chain so old revisions remain readable. Used by {@code jn:valid-at} /
   * {@code jn:open-bitemporal}.
   */
  VALIDTIME((byte) 11),

  /** Versioned, declared grouped aggregates over half-open valid-time intervals. */
  TEMPORAL_AGGREGATE((byte) 12),

  /** Versioned per-projection record change slabs for derived indexes. */
  CHANGE_LOG((byte) 13),

  /**
   * The dictionaries below the value page: symbol tables and whole text values of projections
   * (FMT-274). ID 14 is reserved (FMT-225).
   */
  VALUE((byte) 15);

  /**
   * Unique ID.
   */
  private final byte id;

  IndexType(byte id) {
    this.id = id;
  }

  /** Raw-slot indexes replace duplicate values and use zero-length tombstones. */
  public boolean hasOpaqueValues() {
    return this == PROJECTION || this == TEMPORAL_AGGREGATE || this == CHANGE_LOG;
  }

  public byte getID() {
    return id;
  }

  /**
   * Direct id-indexed lookup table sized from the enum's maximum id; unassigned slots are rejected by
   * {@link #getType(byte)}. Replaces a {@code HashMap<Byte, IndexType>} that was autoboxing the
   * {@code byte} key on every call ({@code IndexType.getType} showed at ~3% of CPU under Temurin C2
   * in the 100M-record scan profile).
   */
  private static final IndexType[] BY_ID;

  static {
    final IndexType[] all = values();
    int max = 0;
    for (final IndexType t : all) {
      if (t.id > max)
        max = t.id;
    }
    BY_ID = new IndexType[max + 1];
    for (final IndexType t : all) {
      // FMT-224, FMT-225: a retired or reserved ID must never name an index type.
      if (FormatReservations.isReservedIndexTypeId(t.id)) {
        throw new ExceptionInInitializerError("IndexType ID " + t.id + " of " + t + " is retired or reserved");
      }
      BY_ID[t.id] = t;
    }
  }

  /**
   * Public method to get the related index type based on the identifier.
   *
   * @param id the identifier for the index type
   * @return the related index type
   */
  public static IndexType getType(final byte id) {
    if (id < 0 || id >= BY_ID.length) {
      throw unknownType(id);
    }
    final IndexType indexType = BY_ID[id];
    if (indexType == null) {
      throw unknownType(id);
    }
    return indexType;
  }

  /** The refusal of an ID no index type has; built off the lookup's hot path. */
  private static IllegalStateException unknownType(final byte id) {
    return new IllegalStateException(FormatReservations.refusedIndexTypeMessage(id, "Unknown IndexType id: " + id));
  }
}
