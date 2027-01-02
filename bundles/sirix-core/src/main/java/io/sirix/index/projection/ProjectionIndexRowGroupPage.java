/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Primitive-column leaf page for a projection index. Each page holds up to {@link #MAX_ROWS}
 * contiguous record projections under a single declared projection. Column layout is declared by
 * the owning {@link io.sirix.index.IndexDef}: index {@code i} in
 * {@code IndexDef#getProjectionFields()} maps onto column slot {@code i} in this page, and the
 * column's primitive shape is determined by {@code IndexDef#getProjectionFieldTypes().get(i)}.
 *
 * <h2>Serialized scan shape (in-memory form)</h2>
 *
 * The page materialises to a sequence of primitive arrays — no boxed collections, no
 * {@code Object[]}, no per-row allocation on the scan hot path. This flat layout deliberately
 * favors fixed-stride, branch-free kernel access (raw 8-byte numerics, raw 4-byte dict-ids) over
 * density: it is what {@link ProjectionIndexByteScan} scans and what the registry holds in memory.
 * <b>Persistence uses the one segmented format owned by
 * {@link ProjectionIndexColumnSegmentCodec}</b>: a zone-map descriptor names separate KEYS, BODY,
 * dictionary, Bloom, and summary segments. Those segments bit-pack this form (frame-of-reference
 * numerics, delta record keys, packed dict-ids, marker-byte presence) and assemble it
 * byte-identically on hydrate.
 *
 * <pre>
 *   int    rowCount              // number of active rows (0..MAX_ROWS)
 *   int    columnCount           // index-aligned with the owning IndexDef
 *   long   firstRecordKey        // first non-exception routing-backbone key
 *   long   lastRecordKey         // last non-exception key; MAX/MIN when none
 *   byte[columnCount] kinds      // 0=NUMERIC_LONG, 1=BOOLEAN, 2=STRING_DICT
 *   long[rowCount] recordKeys    // stable identity, in document order
 *   byte orderExceptionKind      // 0=NONE; 1=DENSE
 *   [kind=DENSE] long[ceil(rowCount/64)] orderExceptionBits
 *                                // bit i = row i is outside the monotone routing backbone
 *
 *   for each column c in [0, columnCount):
 *     long min, max              // per-column zone map
 *
 *     // NUMERIC_LONG:
 *       long[rowCount] values    // raw 8-byte values (fixed stride)
 *
 *     // BOOLEAN:
 *       long[ceil(rowCount/64)] packedBits
 *
 *     // STRING_DICT:
 *       int       localDictSize
 *       int[localDictSize] stringLengths
 *       byte[]    concatenatedUtf8
 *       int[rowCount] dictIds    // raw 4-byte ids (fixed stride)
 *
 *   // ---- presence tail (version 0, mandatory — appended after the column stream):
 *   byte[columnCount] columnFlags     // bit0 = present-but-unrepresentable value seen
 *                                     //        (JSON null, object/array, kind mismatch)
 *                                     // bit1 = non-integral value truncated into a
 *                                     //        NUMERIC_LONG cell
 *   for each column c (only when rowCount &gt; 0):
 *     long[ceil(rowCount/64)] presenceBits  // bit i = field exists on row i
 *   int  tailLength                   // bytes from tail start to before this field
 *   byte version = 0                  // tail-layout version, bumped on change
 *   int  magic = 0x50495831 ("PIX1")
 * </pre>
 *
 * <p>
 * <b>Integrality semantics.</b> Flag bit1 records, per NUMERIC_LONG column, whether any cell was
 * fed from a non-integral number (double / decimal with a fraction) and hence TRUNCATED by
 * {@code Number#longValue()}. Value-exact consumers (aggregates) may serve a numeric column iff the
 * tail is present AND bit1 is clear. Because the evidence lives in the persisted bytes — not in
 * builder memory — the aggregate fast path survives a close/re-open.
 *
 * <p>
 * <b>Presence semantics.</b> The presence bit is set iff the projected field EXISTS on the record —
 * including present-but-unrepresentable values (null / object / array / kind mismatch), which
 * additionally raise the column's unrepresentable flag. Value slots of absent rows hold defaults
 * ({@code 0} / {@code false} / {@code ""}); consumers MUST consult the presence bitmap before
 * trusting a value, and MUST decline columns whose unrepresentable flag is set (a present row's
 * stored default is not the real value), except for timestamp epoch consumers proving
 * {@link #COLUMN_FLAG_PURE_UTC_TIMESTAMP}. Lexical consumers still decline those timestamps. The
 * tail is a mandatory part of the format — {@link #deserialize} rejects payloads without it as
 * corrupt.
 *
 * <h2>Scan hot-path contract</h2>
 *
 * The reader exposes, per column, zero-allocation primitive accessors used by the fused SIMD scan
 * kernel (lands with the query-route commit):
 *
 * <pre>
 *   long   numericValueAt(int col, int row)   // unpacks one value
 *   void   numericValuesInto(int col, long[] out, int off) // bulk unpack
 *   boolean booleanAt(int col, int row)
 *   void   booleanBitsInto(int col, long[] out) // packed 64-way bitmap
 *   int    stringDictIdAt(int col, int row)
 *   byte[] stringBytes(int col, int dictId, int[] lenOut) // raw dict bytes
 * </pre>
 *
 * The scan passes each column's per-row primitives through SIMD predicate kernels reused from
 * {@link io.sirix.page.pax.NumberRegionSimd} and {@link io.sirix.page.pax.BooleanRegion#countTrue},
 * producing a 1024-bit mask; conjunctive predicates AND their masks, popcount gives the count. Zero
 * {@code Object} allocations in the inner loop.
 *
 * <h2>Versioning &amp; storage placement</h2>
 *
 * A row group is not stored as one opaque value. Its zone-map descriptor, KEYS segment, and each
 * column's BODY / DICT / SET_COUNTS / STRING_BLOOM / optional DICT_HASHES segment occupy
 * independent composite-key slots in the projection's {@link io.sirix.index.hot.page.HOTLeafPage}
 * tree. A segment above the inline threshold spills independently to the ordinary
 * {@link io.sirix.page.OverflowPage} mechanism, so one large dictionary does not force the other
 * columns into its CoW unit.
 *
 * <p>
 * Incremental maintenance observes the same boundaries:
 *
 * <ul>
 * <li>No projection-relevant rows changed → zero bytes.</li>
 * <li>A value-only update to an untailed group rewrites the row-group descriptor and only the
 * selected column segments whose length/hash changed; an open tail must fold first.</li>
 * <li>An insert/delete/move rebuilds only its bounded affected row group(s). Proven appends may use
 * {@link ProjectionOpenRowGroupTail}; full segment writes carry byte-identical base segments
 * forward instead of writing them again.</li>
 * </ul>
 *
 * <p>
 * Each of those slots then follows the normal {@link io.sirix.settings.VersioningType} machinery:
 * FULL emits a self-contained HOT page, while DIFFERENTIAL, INCREMENTAL and SLIDING_SNAPSHOT retain
 * their strategy-specific bounded fragment chains and merge entries by key. Projection storage adds
 * no private version chain and therefore preserves the engine's carry-forward and GC rules for all
 * four strategies.
 */
public final class ProjectionIndexRowGroupPage {

  static final byte ORDER_EXCEPTIONS_NONE = 0;
  static final byte ORDER_EXCEPTIONS_DENSE = 1;

  /**
   * Row capacity per leaf. Sized to match the existing {@code
   * Constants.INP_REFERENCE_COUNT} / batch size so the SIMD predicate kernel operates on fixed-width
   * lanes across projection and PAX scans alike.
   */
  public static final int MAX_ROWS = 1024;

  /** Immutable placeholder for absent/unrepresentable local scalar strings. */
  private static final byte[] EMPTY_UTF8 = new byte[0];

  /** Initial number of distinct entries addressable without growing primitive indexes. */
  private static final int INITIAL_STRING_DICTIONARY_CAPACITY = 16;

  /** Build a flat primitive lookup table once linear dictionary probing stops being cheaper. */
  private static final int STRING_DICTIONARY_HASH_THRESHOLD = 8;

  /** A 2x table keeps the open-addressed lookup at or below 50% occupancy. */
  private static final int INITIAL_STRING_DICTIONARY_HASH_CAPACITY = INITIAL_STRING_DICTIONARY_CAPACITY << 1;

  /** Small first slab; geometric growth quickly reaches the page's steady-state high-water mark. */
  private static final int INITIAL_STRING_SLAB_CAPACITY = 4 * 1024;

  /** Do not retain an outlier scalar string slab larger than this across page generations. */
  private static final int MAX_RETAINED_STRING_SLAB_CAPACITY = 1024 * 1024;

  /**
   * Column-kind bytes written into the page header. Order matches
   * {@code IndexDef.getProjectionFieldTypes()} — INR/LON → NUMERIC_LONG, BOOL → BOOLEAN, STR and
   * friends → STRING_DICT.
   */
  public static final byte COLUMN_KIND_NUMERIC_LONG = 0;
  public static final byte COLUMN_KIND_BOOLEAN = 1;
  public static final byte COLUMN_KIND_STRING_DICT = 2;

  /**
   * Double column (docs/PROJECTION_INDEX_STORAGE_REDESIGN.md §2.6): cells store the ORDER-PRESERVING
   * transform of the double bits ({@link ProjectionDoubleEncoding}), so at the storage/layout/codec
   * level this kind is byte-identical to {@link #COLUMN_KIND_NUMERIC_LONG} — every signed-long
   * compare surface (zone maps, FOR packing, predicate kernels with plan-time-transformed literals)
   * works unchanged. Only extraction (encode on write) and value-materialising consumers (aggregates,
   * serving) touch the transform. For this kind, {@link #COLUMN_FLAG_NON_INTEGRAL} means "a stored
   * cell is NOT value-exact" (lossy Big*→double conversion seen) — same fail-closed gate,
   * kind-dependent reading.
   */
  public static final byte COLUMN_KIND_NUMERIC_DOUBLE = 3;

  /**
   * A SET of strings per row — the elements of an array-valued field, dictionary-encoded.
   *
   * <p>
   * The four kinds above are all scalar, so an array-valued field declared as a projection column was
   * recorded as present-but-{@code UNREPRESENTABLE} and the index could not answer anything about it.
   * That left {@code some $g in $m.genres[] satisfies $g eq "..."} with no index to use and only the
   * storage path to run on, which is where it stayed an order of magnitude behind a columnar engine.
   *
   * <p>
   * Storage mirrors {@link #COLUMN_KIND_STRING_DICT} — one per-leaf dictionary, ids bit-packed — with
   * one addition: a per-row ELEMENT COUNT, since a set is variable length. Rows are laid out
   * consecutively, so row {@code r}'s elements are the {@code counts[r]} ids following the sum of the
   * counts before it.
   *
   * <p>
   * What makes this worth its own kind rather than a scan over the storage pages: a membership test
   * resolves the literal against the leaf's dictionary ONCE, and a literal the dictionary does not
   * hold rules out every row in the leaf without touching a single element.
   */
  public static final byte COLUMN_KIND_STRING_SET = 4;

  /**
   * A string column whose cells store ids into the resource-wide {@link GlobalValueDictionary}
   * instead of into a per-leaf dictionary.
   *
   * <p>
   * {@link #COLUMN_KIND_STRING_DICT} is the right shape for a column with a few dozen distinct values
   * and the wrong one for a column with millions. A per-leaf dictionary stores a recurring value once
   * <em>per leaf</em> — hundreds of copies of the same string across a large resource — so the
   * column's bytes come out roughly the size of the raw strings, and because nothing about a per-leaf
   * id is comparable across leaves, group identity has to be recovered by hashing the bytes back out
   * of every leaf's dictionary.
   *
   * <p>
   * Here the id IS the identity, resource-wide. Grouping becomes an integer group-by, distinct
   * counting a fold over integers, and equality an integer compare after one dictionary probe. There
   * is no per-leaf dictionary and no dict-entry hash segment: both exist only to recover what the id
   * already says.
   *
   * <p>
   * <b>Storage is byte-identical to {@link #COLUMN_KIND_NUMERIC_LONG}</b> — the cells are integers,
   * zone-mapped and bit-packed exactly like any other integer column. That is deliberate and follows
   * the precedent {@link #COLUMN_KIND_NUMERIC_DOUBLE} already set: every layout-level surface (zone
   * maps, packing, presence, segment codecs) works unchanged, and only the sites that care what the
   * integer MEANS need to know about the kind. {@link #isLongLaneKind} is the predicate layout sites
   * test; {@link #isNumericKind} stays what it was, so nothing that treats a column as arithmetically
   * numeric — a sum, an average, a min that must return a value rather than an id — can pick this
   * kind up by accident.
   */
  public static final byte COLUMN_KIND_STRING_GLOBAL = 5;

  /**
   * A column declared {@code xs:dateTime}, stored as EPOCH SECONDS UTC in the long lane.
   *
   * <p>
   * The document holds ISO-8601 text ({@code dddd-dd-ddTdd:dd:dd}); a per-leaf string dictionary over
   * it costs ~25 B/row and turns every sort, group and comparison into string work. The epoch is one
   * bit-packed integer per row that FOR-packs, zone-maps, sorts, groups and compares through the
   * NUMERIC_LONG kernels untouched, and {@link ProjectionTemporalCodec} maps back to the exact
   * original bytes on emission. That round trip is what makes the kind lossless, and it holds only
   * for zone-less cells; Z-suffixed cells use the existing unrepresentable flag to preserve text —
   * see {@link ProjectionTemporalCodec}.
   *
   * <p>
   * <b>Storage is byte-identical to {@link #COLUMN_KIND_NUMERIC_LONG}</b>, the precedent
   * {@link #COLUMN_KIND_NUMERIC_DOUBLE} and {@link #COLUMN_KIND_STRING_GLOBAL} already set: every
   * layout surface tests {@link #isLongLaneKind} and needs no change. What the kind byte buys is the
   * two things a bare long cannot say — that emission must FORMAT the cell, and that a string literal
   * compared against it must be mapped to a numeric bound. {@link #isNumericKind} stays false: an
   * epoch is not a quantity to sum or average, and a served {@code sum} over one would answer where
   * the interpreter raises.
   */
  public static final byte COLUMN_KIND_TIMESTAMP = 6;

  /**
   * A column declared {@code xs:date}, stored as EPOCH DAYS UTC in the long lane. The date twin of
   * {@link #COLUMN_KIND_TIMESTAMP}, with canonical text {@code dddd-dd-dd}.
   */
  public static final byte COLUMN_KIND_DATE = 7;

  /**
   * A string column whose cells store ids into the SEGMENT dictionary of the segment this row group
   * lies in — the same dictionary the document pages of that segment minted into, and the same one
   * the seal writes.
   *
   * <p>
   * {@link #COLUMN_KIND_STRING_GLOBAL} stores the strings once per RESOURCE, which is why it
   * collapses a column that {@link #COLUMN_KIND_STRING_DICT} would store once per leaf. It pays for
   * that with a dictionary that is rewritten as it grows and accumulates every dead value of the
   * resource for all time. This kind keeps the collapse and bounds both: the dictionary is one
   * segment's, its graveyard is that segment's own churn, and a value update costs zero dictionary
   * bytes because the write path only appends.
   *
   * <p>
   * <b>Storage is byte-identical to {@link #COLUMN_KIND_NUMERIC_LONG}</b>, the precedent every
   * long-lane kind follows. What the kind byte buys is the one thing kind 5 can assume and this
   * cannot: an id is identity only WITHIN its segment. Two segments hand the same id to different
   * values, so a group identity, a distinct count or an equality against a literal must be per
   * segment and merged across segments by VALUE — a bitset over the row ids per segment, then one
   * string hash per (segment, distinct id) for the merge. Nothing may treat these cells the way kind
   * 5's are treated, which is why the kind is separate rather than a flag on kind 5.
   *
   * <p>
   * The segment itself is not stored: a row group never straddles a boundary (the builder cuts
   * there), so it is the segment its {@code firstRecordKey} falls in, which the directory answers.
   */
  public static final byte COLUMN_KIND_STRING_SEGMENT = 8;

  /** The highest kind byte this build understands; readers reject anything above it as corrupt. */
  public static final byte MAX_COLUMN_KIND = COLUMN_KIND_STRING_SEGMENT;

  /** {@code true} for the two numeric kinds, whose storage layout is identical. */
  public static boolean isNumericKind(final byte kind) {
    return kind == COLUMN_KIND_NUMERIC_LONG || kind == COLUMN_KIND_NUMERIC_DOUBLE;
  }

  /** {@code true} for the two declared temporal kinds. */
  public static boolean isTemporalKind(final byte kind) {
    return kind == COLUMN_KIND_TIMESTAMP || kind == COLUMN_KIND_DATE;
  }

  /**
   * {@code true} for every kind whose cells are signed longs on which NUMERIC order IS value order
   * and numeric equality IS value equality — {@link #COLUMN_KIND_NUMERIC_LONG} and the two temporal
   * kinds.
   *
   * <p>
   * The predicate for kernels that ORDER or GROUP cells: a min/max selection, a sort key, a group
   * identity, a range or equality predicate. Deliberately narrower than {@link #isLongLaneKind} at
   * both ends. {@link #COLUMN_KIND_STRING_GLOBAL} is excluded because a dictionary id orders by first
   * intern, not by value. {@link #COLUMN_KIND_NUMERIC_DOUBLE} is excluded because its cells are an
   * order-preserving TRANSFORM: sites that admit it must transform their literals too, which is a
   * decision each one makes explicitly rather than inheriting from a predicate.
   *
   * <p>
   * Wider than {@link #isNumericKind} at the temporal end, and only for ordering: a caller that
   * MATERIALISES a cell admitted here must ask {@link #isTemporalKind} and format, or it emits an
   * epoch where the document held text.
   */
  public static boolean isOrderedLongKind(final byte kind) {
    return kind == COLUMN_KIND_NUMERIC_LONG || isTemporalKind(kind);
  }

  /**
   * The kinds whose cells are ordered like their values when they are compared with each other: the
   * {@link #isOrderedLongKind ordered-long} ones, and {@link #COLUMN_KIND_NUMERIC_DOUBLE}, whose
   * transform keeps the order. For sort keys and extrema of one column; a literal has to be
   * transformed before it meets a cell of a double.
   */
  public static boolean isSortableLongKind(final byte kind) {
    return isOrderedLongKind(kind) || kind == COLUMN_KIND_NUMERIC_DOUBLE;
  }

  /**
   * {@code true} for every kind stored as one signed long per row — the two numeric kinds and
   * {@link #COLUMN_KIND_STRING_GLOBAL}.
   *
   * <p>
   * The predicate for LAYOUT sites only: anything that packs, unpacks, zone-maps, skips or copies
   * cells without interpreting them. A site that interprets a cell as a number must keep using
   * {@link #isNumericKind}, because a global string id is an integer that is not a quantity — summing
   * it, averaging it or returning it as a minimum are all wrong answers rather than slow ones.
   */
  public static boolean isLongLaneKind(final byte kind) {
    return kind == COLUMN_KIND_NUMERIC_LONG || kind == COLUMN_KIND_NUMERIC_DOUBLE || isDictionaryIdKind(kind)
        || isTemporalKind(kind);
  }

  /**
   * {@code true} for the two kinds whose cells are DICTIONARY IDS rather than values —
   * {@link #COLUMN_KIND_STRING_GLOBAL} and {@link #COLUMN_KIND_STRING_SEGMENT}.
   *
   * <p>
   * The predicate for sites that must not treat a cell as a quantity or as its own order. It says
   * nothing about the SCOPE of the id, which is the difference between the two: a site that resolves
   * an id to bytes, groups by it or compares it against a literal must additionally ask
   * {@link #isSegmentScopedIdKind}, because a segment-scoped id means nothing without its segment.
   */
  public static boolean isDictionaryIdKind(final byte kind) {
    return kind == COLUMN_KIND_STRING_GLOBAL || kind == COLUMN_KIND_STRING_SEGMENT;
  }

  /**
   * {@code true} when a cell's id is identity only within this row group's segment. Every site that
   * derives meaning from an id — resolution, grouping, distinct counting, equality against a literal
   * — must either handle the segment or refuse.
   */
  public static boolean isSegmentScopedIdKind(final byte kind) {
    return kind == COLUMN_KIND_STRING_SEGMENT;
  }

  /** Footer magic of the presence tail ("PIX1" little-endian). */
  public static final int PRESENCE_TAIL_MAGIC = 0x50495831;

  /**
   * Version byte stored between the tail length and the footer magic. Future tail-layout changes bump
   * this instead of minting a new magic; readers reject unknown values as corrupt.
   */
  public static final byte PRESENCE_TAIL_VERSION = 0;

  /**
   * Column flag bit: a present-but-unrepresentable value (null / object / array / kind mismatch) was
   * seen.
   */
  public static final byte COLUMN_FLAG_UNREPRESENTABLE = 0x01;

  /**
   * Column flag bit: a NUMERIC_LONG cell was fed from a non-integral number and truncated by
   * {@code Number#longValue()} — value-exact consumers must decline the column.
   */
  public static final byte COLUMN_FLAG_NON_INTEGRAL = 0x02;

  /**
   * NUMERIC_DOUBLE interpretation of the kind-specific provenance bit: every PRESENT, representable
   * cell of the column on this leaf was extracted from a {@code Double} source. A POSITIVE assertion
   * — the bit's absence (old bytes, provenance-free fabrication paths, any non-Double source) fails
   * closed to count-only serving. Under this bit the interpreted fallback provably aggregates the
   * column in double space and types the result {@code xs:double}, so sum/avg/min/max serving can be
   * made digit-and-type-identical. Integer/Long/Big* sources clear the bit even when the double
   * conversion is exact (the fallback would surface {@code Dec}), and {@code Float} sources clear it
   * too (the fallback wraps them as {@code xs:float} and accumulates in FLOAT arithmetic, surfacing
   * {@code Flt}) — the bar is result-type parity, not representability.
   */
  public static final byte COLUMN_FLAG_PURE_DOUBLE_SOURCE = 0x04;

  /**
   * For TIMESTAMP columns the provenance bit asserts that every present cell is a canonical
   * Z-suffixed UTC timestamp. Its epoch lane is safe for dateTime comparisons even though the lexical
   * unrepresentable bit preserves the original Z spelling for text consumers. Kind-specific reuse
   * keeps the persisted flag layout unchanged; missing provenance declines.
   */
  public static final byte COLUMN_FLAG_PURE_UTC_TIMESTAMP = 0x04;

  static final int MAX_ORDER_LABEL_BYTES = 1 << 18;

  /** Number of populated rows on this page, {@code 0..MAX_ROWS}. */
  private int rowCount;

  /** Column count, matching the owning {@code IndexDef#getProjectionFields().size()}. */
  private final int columnCount;

  /**
   * {@code long[rowCount]} — record nodeKey per row. {@code null} until {@link #ensureCapacity} runs.
   */
  private long[] recordKeys;

  /** Flat Dewey-ID lane and row offsets, bounded independently of row capacity. */
  private byte[] orderLabelBytes;
  private int[] orderLabelOffsets;
  private int orderLabelLength;

  /**
   * Per-row document-order exception flags. Stable node keys identify records but do not order them:
   * rows marked here are located through the sparse exact locator, while unmarked rows form the
   * strictly-increasing key backbone addressed by the leaf fences.
   */
  private long[] orderExceptionBits;

  /** Logical presence is separate from retained builder scratch after page reuse. */
  private boolean hasOrderExceptions;

  /** Per-column kind byte from {@link #COLUMN_KIND_NUMERIC_LONG} / …. */
  private final byte[] columnKinds;

  /**
   * Per-column numeric values. Slot {@code c} is valid iff
   * {@code columnKinds[c] == COLUMN_KIND_NUMERIC_LONG}. {@code long[MAX_ROWS]}, allocated lazily in
   * {@link #ensureCapacity}.
   */
  private final long[][] numericCols;

  /**
   * Per-column boolean values, 64-way bit-packed (matches {@link io.sirix.page.pax.BooleanRegion}
   * format for the {@code countTrue}/{@code decodeAt} kernels). Slot {@code c} valid iff
   * {@code columnKinds[c] == COLUMN_KIND_BOOLEAN}. Length {@code ceil(MAX_ROWS / 64)}.
   */
  private final long[][] booleanCols;

  /**
   * Per-column dict-id values. Slot {@code c} valid iff
   * {@code columnKinds[c] == COLUMN_KIND_STRING_DICT}. Paired with either the build-time slab or the
   * legacy {@link #stringDicts} representation. {@code int[MAX_ROWS]}.
   */
  private final int[][] stringDictIdCols;

  /**
   * Per-column legacy local string dictionary. Deserialised dictionaries and STRING_SET columns keep
   * the historical null-terminated {@code byte[][]} representation. A newly-built scalar STRING_DICT
   * column instead lives in {@link #stringDictSlabs}; this slot is normally null until the public
   * compatibility accessor materialises a detached view.
   */
  private final byte[][][] stringDicts;

  /**
   * Per-column grow-only UTF-8 slab for newly-built scalar STRING_DICT dictionaries. Entry bytes are
   * addressed by {@link #stringDictOffsets} and {@link #stringDictLengths}; one retained array per
   * column replaces one exact-sized array per distinct value.
   */
  private final byte[][] stringDictSlabs;

  /** Start offset of each live slab-backed dictionary entry. */
  private final int[][] stringDictOffsets;

  /** Byte length of each live slab-backed dictionary entry. */
  private final int[][] stringDictLengths;

  /** Live entry count for a slab-backed scalar dictionary. */
  private final int[] stringDictSizes;

  /** Live byte count in each grow-only slab. Normal capacity is retained across builder reuse. */
  private final int[] stringDictSlabLengths;

  /** Per-entry UTF-8 hashes for slab dictionaries whose primitive lookup index has been activated. */
  private final int[][] stringDictHashes;

  /**
   * Open-addressed hash slots for slab dictionaries. A slot stores {@code dictId + 1}; zero is the
   * empty marker. The table is activated lazily so genuinely tiny dictionaries retain the cheaper
   * linear path, then retained across builder reuse like the slab itself.
   */
  private final int[][] stringDictHashSlots;

  /** Whether the current page generation crossed the hash-index cardinality threshold. */
  private final boolean[] stringDictHashActive;

  /**
   * Per-column resource-wide value dictionary for {@link #COLUMN_KIND_STRING_GLOBAL}. Slot {@code c}
   * is non-null exactly when column {@code c} carries that kind; the builder owns the writers and
   * shares one per column across every leaf, which is the whole point — a value interned in leaf 1
   * keeps its id in leaf 10000.
   */
  private GlobalValueDictionaryEncoder[] globalDicts;

  /**
   * Per-column element counts for {@link #COLUMN_KIND_STRING_SET}: how many dict ids row {@code r}
   * contributes. A set is variable length, so this is what turns the flat id run into rows.
   * {@code int[MAX_ROWS]}.
   */
  private final int[][] stringSetCountCols;

  /**
   * Per-column FLAT dict ids for {@link #COLUMN_KIND_STRING_SET}, rows consecutive in append order.
   * Grown amortised because a leaf's total element count is not known up front; the paired
   * {@link #stringSetLen} is the live length, since the array is over-allocated.
   */
  private final int[][] stringSetIdCols;

  /** Live length of {@link #stringSetIdCols}{@code [c]}. */
  private final int[] stringSetLen;

  /**
   * Per-column zone-map min / max. For numeric columns: inclusive value range. For boolean:
   * irrelevant ({@code 0} → has-false-only, {@code 1} → has-true-only, {@code -1} → both). For dict
   * columns: min / max dict-id observed.
   */
  private final long[] columnMin;
  private final long[] columnMax;

  /** Normal routing-backbone bounds; exception-only and rowless leaves carry MAX/MIN sentinels. */
  private long firstRecordKey;
  private long lastRecordKey;

  /**
   * Per-column presence bitmap, 64-way packed like {@link #booleanCols}. Bit {@code i} of column
   * {@code c} is set iff the projected field exists on row {@code i}'s record. Allocated in
   * {@link #ensureCapacity} for ALL column kinds.
   */
  private final long[][] presenceCols;

  /**
   * Per-column flag: a PRESENT row carried a value the column kind cannot represent (JSON null,
   * nested object/array, or a kind mismatch such as a string in a NUMERIC_LONG column). Value-exact
   * consumers must decline the column — the stored default is not the real value. Timestamp epoch
   * consumers may bypass the lexical flag only under {@link #COLUMN_FLAG_PURE_UTC_TIMESTAMP}.
   */
  private final boolean[] columnUnrepresentable;

  /**
   * Per-column flag: a NUMERIC_LONG cell on THIS leaf was fed from a non-integral number and
   * truncated. Persisted in the presence tail (flag bit1) so value-exact consumers can keep serving
   * the column after a close/re-open.
   */
  private final boolean[] columnNonIntegral;

  /**
   * Per-column sticky inverse of the kind-specific provenance bit: a present NUMERIC_DOUBLE cell
   * lacked {@code Double} source typing, or a TIMESTAMP cell lacked canonical UTC provenance.
   * Provenance-free callers fail closed. Meaningless for other kinds (never serialized).
   */
  private final boolean[] columnSawImpureSource;

  /**
   * Initialise an empty page for the declared column shape. The actual per-column primitive arrays
   * are materialised on first {@link #ensureCapacity} call (which writer / reader paths trigger).
   */
  public ProjectionIndexRowGroupPage(final byte[] columnKinds) {
    this.columnCount = columnKinds.length;
    this.columnKinds = columnKinds.clone();
    this.numericCols = new long[columnCount][];
    this.booleanCols = new long[columnCount][];
    this.stringDictIdCols = new int[columnCount][];
    this.stringDicts = new byte[columnCount][][];
    this.stringDictSlabs = new byte[columnCount][];
    this.stringDictOffsets = new int[columnCount][];
    this.stringDictLengths = new int[columnCount][];
    this.stringDictSizes = new int[columnCount];
    this.stringDictSlabLengths = new int[columnCount];
    this.stringDictHashes = new int[columnCount][];
    this.stringDictHashSlots = new int[columnCount][];
    this.stringDictHashActive = new boolean[columnCount];
    this.stringSetCountCols = new int[columnCount][];
    this.stringSetIdCols = new int[columnCount][];
    this.stringSetLen = new int[columnCount];
    this.presenceCols = new long[columnCount][];
    this.columnUnrepresentable = new boolean[columnCount];
    this.columnNonIntegral = new boolean[columnCount];
    this.columnSawImpureSource = new boolean[columnCount];
    this.columnMin = new long[columnCount];
    this.columnMax = new long[columnCount];
    for (int c = 0; c < columnCount; c++) {
      columnMin[c] = Long.MAX_VALUE;
      columnMax[c] = Long.MIN_VALUE;
    }
    this.firstRecordKey = Long.MAX_VALUE;
    this.lastRecordKey = Long.MIN_VALUE;
  }

  public int getRowCount() {
    return rowCount;
  }

  /**
   * Column count of a serialised raw leaf payload — the single canonical reader of the header layout
   * (bytes 4..7, little-endian). Callers must pass a payload of at least 8 bytes.
   */
  public static int columnCountOf(final byte[] rawPayload) {
    return (rawPayload[4] & 0xFF) | ((rawPayload[5] & 0xFF) << 8) | ((rawPayload[6] & 0xFF) << 16)
        | ((rawPayload[7] & 0xFF) << 24);
  }

  public int getColumnCount() {
    return columnCount;
  }

  public byte columnKind(final int column) {
    return columnKinds[column];
  }

  public long firstRecordKey() {
    return firstRecordKey;
  }

  public long lastRecordKey() {
    return lastRecordKey;
  }

  public long columnMin(final int column) {
    return columnMin[column];
  }

  public long columnMax(final int column) {
    return columnMax[column];
  }

  public long[] recordKeys() {
    return recordKeys;
  }

  byte[] orderLabelBytes() {
    return orderLabelBytes;
  }

  int[] orderLabelOffsets() {
    return orderLabelOffsets;
  }

  int orderLabelLength() {
    return orderLabelLength;
  }

  byte[] copyOrderLabelAt(final int row) {
    if (row < 0 || row >= rowCount) {
      throw new IndexOutOfBoundsException("projection row out of range: " + row);
    }
    return Arrays.copyOfRange(orderLabelBytes, orderLabelOffsets[row], orderLabelOffsets[row + 1]);
  }

  /** Reserve one lane for the known slice. The append checks still decide where to split. */
  static ProjectionIndexRowGroupPage forRewrite(final byte[] kinds, final List<byte[]> labels, final int from,
      final int count) {
    Objects.checkFromIndexSize(from, count, labels.size());
    final int end = from + Math.min(count, MAX_ROWS);
    int used = 0;
    int capacity = 0;
    for (int row = from; row < end; row++) {
      final byte[] label = labels.get(row);
      final int required = orderLabelAppendBytes(label);
      if (required > MAX_ORDER_LABEL_BYTES - used) {
        break;
      }
      // Only the current row needs room for its temporary four-byte ordinal.
      capacity = used + required;
      used += label.length;
    }
    final var page = new ProjectionIndexRowGroupPage(kinds);
    if (capacity > 0) {
      page.orderLabelBytes = new byte[capacity];
    }
    return page;
  }

  /** The label bytes one appended row adds to {@link #orderLabelBytes()}. */
  static int orderLabelAppendBytes(final byte[] label) {
    return Math.max(label.length, Integer.BYTES);
  }

  boolean canAppendOrderLabel(final byte[] label) {
    if (label == null || label.length == 0) {
      throw new IllegalArgumentException("projection order label must not be empty");
    }
    final int appendBytes = Math.max(label.length, Integer.BYTES);
    if (rowCount == MAX_ROWS || Math.addExact(orderLabelLength, appendBytes) > MAX_ORDER_LABEL_BYTES) {
      return false;
    }
    if (rowCount > 0 && compareOrderLabels(orderLabelBytes, orderLabelOffsets[rowCount - 1],
        orderLabelOffsets[rowCount], label, 0, label.length) >= 0) {
      throw new IllegalStateException("projection Dewey order labels are not strictly increasing");
    }
    return true;
  }

  void replaceLastOrderLabel(final byte[] label) {
    if (rowCount == 0 || label == null || label.length == 0) {
      throw new IllegalArgumentException("a non-empty Dewey order label requires an appended row");
    }
    final int row = rowCount - 1;
    final int replacementStart = orderLabelOffsets[row];
    final int required = Math.addExact(replacementStart, label.length);
    if (required > MAX_ORDER_LABEL_BYTES) {
      throw new IllegalStateException(
          "projection row group exceeds the bounded Dewey order-label lane of " + MAX_ORDER_LABEL_BYTES + " bytes");
    }
    if (row > 0 && compareOrderLabels(orderLabelBytes, orderLabelOffsets[row - 1], replacementStart, label, 0,
        label.length) >= 0) {
      throw new IllegalStateException("projection Dewey order labels are not strictly increasing");
    }
    ensureOrderLabelCapacity(required);
    orderLabelLength = replacementStart;
    System.arraycopy(label, 0, orderLabelBytes, orderLabelLength, label.length);
    orderLabelLength += label.length;
    orderLabelOffsets[row + 1] = orderLabelLength;
  }

  public long[] orderExceptionBits() {
    return hasOrderExceptions
        ? orderExceptionBits
        : null;
  }

  public boolean hasOrderExceptions() {
    return hasOrderExceptions;
  }

  public boolean orderExceptionAt(final int row) {
    if (row < 0 || row >= rowCount) {
      throw new IndexOutOfBoundsException("projection row out of range: " + row);
    }
    return hasOrderExceptions && (orderExceptionBits[row >>> 6] & (1L << (row & 63))) != 0;
  }

  public long[] numericColumn(final int column) {
    return numericCols[column];
  }

  public long[] booleanColumnBits(final int column) {
    return booleanCols[column];
  }

  public int[] stringDictIdColumn(final int column) {
    return stringDictIdCols[column];
  }

  /** Per-row element counts of a {@link #COLUMN_KIND_STRING_SET} column. */
  public int[] stringSetCountColumn(final int column) {
    return stringSetCountCols[column];
  }

  /** Flat dict ids of a {@link #COLUMN_KIND_STRING_SET} column, rows consecutive. */
  public int[] stringSetIdColumn(final int column) {
    return stringSetIdCols[column];
  }

  /** Live number of elements in {@link #stringSetIdColumn}. */
  public int stringSetLength(final int column) {
    return stringSetLen[column];
  }

  /**
   * How many entries column {@code column}'s per-leaf dictionary holds.
   *
   * @param column the column ordinal
   * @return the live entry count, {@code 0} for a column with no per-leaf dictionary
   */
  public int stringDictionarySize(final int column) {
    checkColumn(column);
    if (stringDictSlabs[column] != null) {
      return stringDictSizes[column];
    }
    final byte[][] dict = stringDicts[column];
    if (dict == null) {
      return 0;
    }
    for (int i = 0; i < dict.length; i++) {
      if (dict[i] == null) {
        return i;
      }
    }
    return dict.length;
  }

  /**
   * Historical {@code byte[][]} dictionary accessor.
   *
   * <p>
   * A slab-backed scalar dictionary is materialised at most once per live page generation. Each entry
   * is detached from the page-owned slab, so retaining or mutating the returned compatibility view
   * cannot corrupt codecs, scans, later reuse of the page builder, or already-emitted output.
   * Production consumers use the range accessors below and never invoke this method.
   */
  public synchronized byte[][] stringDictionary(final int column) {
    checkColumn(column);
    final byte[][] existing = stringDicts[column];
    if (existing != null || stringDictSlabs[column] == null) {
      return existing;
    }
    final int size = stringDictSizes[column];
    final byte[][] materialized = new byte[Math.max(16, size)][];
    final byte[] slab = stringDictSlabs[column];
    final int[] offsets = stringDictOffsets[column];
    final int[] lengths = stringDictLengths[column];
    for (int i = 0; i < size; i++) {
      final int length = lengths[i];
      if (length == 0) {
        materialized[i] = EMPTY_UTF8;
      } else {
        final byte[] entry = new byte[length];
        System.arraycopy(slab, offsets[i], entry, 0, length);
        materialized[i] = entry;
      }
    }
    stringDicts[column] = materialized;
    return materialized;
  }

  /** Borrowed backing array for one dictionary entry; pair with offset and length below. */
  public byte[] stringDictionaryEntryBacking(final int column, final int dictId) {
    checkDictionaryEntry(column, dictId);
    final byte[] slab = stringDictSlabs[column];
    return slab != null
        ? slab
        : stringDicts[column][dictId];
  }

  /** Start of one entry in {@link #stringDictionaryEntryBacking}. */
  public int stringDictionaryEntryOffset(final int column, final int dictId) {
    checkDictionaryEntry(column, dictId);
    return stringDictSlabs[column] != null
        ? stringDictOffsets[column][dictId]
        : 0;
  }

  /** Byte length of one entry in {@link #stringDictionaryEntryBacking}. */
  public int stringDictionaryEntryLength(final int column, final int dictId) {
    checkDictionaryEntry(column, dictId);
    return stringDictSlabs[column] != null
        ? stringDictLengths[column][dictId]
        : stringDicts[column][dictId].length;
  }

  /** Whether this column currently owns one flat scalar-dictionary backing array. */
  boolean stringDictionaryIsSlabBacked(final int column) {
    checkColumn(column);
    return stringDictSlabs[column] != null;
  }

  /** Borrowed flat backing for FSST; valid only while the builder-owned page is borrowed. */
  byte[] stringDictionaryFlatBacking(final int column) {
    if (!stringDictionaryIsSlabBacked(column)) {
      throw new IllegalStateException("column " + column + " is not slab-backed");
    }
    return stringDictSlabs[column];
  }

  /** Borrowed entry offsets parallel to {@link #stringDictionaryFlatBacking}. */
  int[] stringDictionaryFlatOffsets(final int column) {
    if (!stringDictionaryIsSlabBacked(column)) {
      throw new IllegalStateException("column " + column + " is not slab-backed");
    }
    return stringDictOffsets[column];
  }

  /** Borrowed entry lengths parallel to {@link #stringDictionaryFlatBacking}. */
  int[] stringDictionaryFlatLengths(final int column) {
    if (!stringDictionaryIsSlabBacked(column)) {
      throw new IllegalStateException("column " + column + " is not slab-backed");
    }
    return stringDictLengths[column];
  }

  private void checkColumn(final int column) {
    if (column < 0 || column >= columnCount) {
      throw new IndexOutOfBoundsException("column " + column + " outside [0, " + columnCount + ")");
    }
  }

  private void checkDictionaryEntry(final int column, final int dictId) {
    checkColumn(column);
    if (stringDictSlabs[column] != null) {
      final int size = stringDictSizes[column];
      if (dictId < 0 || dictId >= size) {
        throw new IndexOutOfBoundsException(
            "dictionary id " + dictId + " outside [0, " + size + ") for column " + column);
      }
      return;
    }
    final byte[][] dictionary = stringDicts[column];
    if (dictId < 0 || dictionary == null || dictId >= dictionary.length || dictionary[dictId] == null) {
      throw new IndexOutOfBoundsException("dictionary id " + dictId + " is not live for column " + column);
    }
  }

  /** 64-way packed presence bits of {@code column}. */
  public long[] presenceColumnBits(final int column) {
    return presenceCols[column];
  }

  /**
   * Whether {@code column} saw a present-but-unrepresentable value (null / object / array /
   * mismatch).
   */
  public boolean columnUnrepresentable(final int column) {
    return columnUnrepresentable[column];
  }

  /**
   * Whether a NUMERIC_LONG cell of {@code column} on this leaf was truncated from a non-integral
   * number.
   */
  public boolean columnNumericNonIntegral(final int column) {
    return columnNonIntegral[column];
  }

  /**
   * {@code true} iff column {@code column} is a NUMERIC_DOUBLE column whose every appended present
   * cell carried {@link #COLUMN_FLAG_PURE_DOUBLE_SOURCE} provenance. {@code false} for every other
   * kind.
   */
  public boolean columnPureDoubleSource(final int column) {
    return columnKinds[column] == COLUMN_KIND_NUMERIC_DOUBLE && !columnSawImpureSource[column];
  }

  /** True only when present timestamp cells have explicit canonical UTC provenance. */
  public boolean columnPureUtcTimestamp(final int column) {
    return columnKinds[column] == COLUMN_KIND_TIMESTAMP && !columnSawImpureSource[column];
  }

  /**
   * Reassemble a page from decoded canonical segments. Arrays are adopted (not copied): the segment
   * assembler hands over freshly built arrays sized for {@code rowCount}, which is all
   * {@link #serialize()} ever reads. Package-private on purpose — the only legitimate caller is the
   * canonical segment codec.
   */
  static ProjectionIndexRowGroupPage reconstruct(final byte[] kinds, final int rowCount, final long firstRecordKey,
      final long lastRecordKey, final long[] recordKeys, final long[] columnMin, final long[] columnMax,
      final long[][] numericCols, final long[][] booleanCols, final int[][] stringDictIdCols,
      final byte[][][] stringDicts, final long[][] presenceCols, final byte[] columnFlags) {
    return reconstruct(kinds, rowCount, firstRecordKey, lastRecordKey, recordKeys, null, columnMin, columnMax,
        numericCols, booleanCols, stringDictIdCols, stringDicts, null, null, presenceCols, columnFlags);
  }

  /** As above, carrying {@link #COLUMN_KIND_STRING_SET} columns' counts and flat element runs. */
  static ProjectionIndexRowGroupPage reconstruct(final byte[] kinds, final int rowCount, final long firstRecordKey,
      final long lastRecordKey, final long[] recordKeys, final long[] columnMin, final long[] columnMax,
      final long[][] numericCols, final long[][] booleanCols, final int[][] stringDictIdCols,
      final byte[][][] stringDicts, final int[][] setCountCols, final int[][] setElemCols, final long[][] presenceCols,
      final byte[] columnFlags) {
    return reconstruct(kinds, rowCount, firstRecordKey, lastRecordKey, recordKeys, null, columnMin, columnMax,
        numericCols, booleanCols, stringDictIdCols, stringDicts, setCountCols, setElemCols, presenceCols, columnFlags);
  }

  /** Reassembly form carrying the persisted document-order exception bitmap from KEYS. */
  static ProjectionIndexRowGroupPage reconstruct(final byte[] kinds, final int rowCount, final long firstRecordKey,
      final long lastRecordKey, final long[] recordKeys, final long[] orderExceptionBits, final long[] columnMin,
      final long[] columnMax, final long[][] numericCols, final long[][] booleanCols, final int[][] stringDictIdCols,
      final byte[][][] stringDicts, final int[][] setCountCols, final int[][] setElemCols, final long[][] presenceCols,
      final byte[] columnFlags) {
    return reconstruct(kinds, rowCount, firstRecordKey, lastRecordKey, recordKeys, orderExceptionBits, null, null, 0,
        columnMin, columnMax, numericCols, booleanCols, stringDictIdCols, stringDicts, setCountCols, setElemCols,
        presenceCols, columnFlags);
  }

  static ProjectionIndexRowGroupPage reconstruct(final byte[] kinds, final int rowCount, final long firstRecordKey,
      final long lastRecordKey, final long[] recordKeys, final long[] orderExceptionBits, final byte[] orderLabelBytes,
      final int[] orderLabelOffsets, final int orderLabelLength, final long[] columnMin, final long[] columnMax,
      final long[][] numericCols, final long[][] booleanCols, final int[][] stringDictIdCols,
      final byte[][][] stringDicts, final int[][] setCountCols, final int[][] setElemCols, final long[][] presenceCols,
      final byte[] columnFlags) {
    final ProjectionIndexRowGroupPage page = new ProjectionIndexRowGroupPage(kinds);
    page.rowCount = rowCount;
    page.firstRecordKey = firstRecordKey;
    page.lastRecordKey = lastRecordKey;
    page.recordKeys = recordKeys;
    page.orderExceptionBits = orderExceptionBits;
    page.hasOrderExceptions = orderExceptionBits != null;
    validateOrderMetadata(rowCount, firstRecordKey, lastRecordKey, recordKeys, orderExceptionBits);
    if (orderLabelBytes == null || orderLabelOffsets == null) {
      page.installSyntheticOrderLabels(rowCount);
    } else {
      validateOrderLabels(rowCount, orderLabelBytes, orderLabelOffsets, orderLabelLength);
      page.orderLabelBytes = orderLabelBytes;
      page.orderLabelOffsets = orderLabelOffsets;
      page.orderLabelLength = orderLabelLength;
    }
    for (int c = 0; c < page.columnCount; c++) {
      page.columnMin[c] = columnMin[c];
      page.columnMax[c] = columnMax[c];
      page.numericCols[c] = numericCols[c];
      page.booleanCols[c] = booleanCols[c];
      page.stringDictIdCols[c] = stringDictIdCols[c];
      if (setCountCols != null && setCountCols[c] != null) {
        page.stringSetCountCols[c] = setCountCols[c];
        page.stringSetIdCols[c] = setElemCols[c];
        page.stringSetLen[c] = setElemCols[c].length;
      }
      page.stringDicts[c] = stringDicts[c];
      page.presenceCols[c] = presenceCols[c];
      // The decoders hand the persisted flag byte through VERBATIM — one parse site here
      // instead of exploded boolean[]s at every decoder (a new flags bit changes exactly
      // this loop and columnFlagsByte, nothing else).
      final byte flags = columnFlags[c];
      page.columnUnrepresentable[c] = (flags & COLUMN_FLAG_UNREPRESENTABLE) != 0;
      page.columnNonIntegral[c] = (flags & COLUMN_FLAG_NON_INTEGRAL) != 0;
      // Inverse-sticky: double/timestamp bytes without the purity bit
      // reconstruct as impure and STAY impure through any re-encode cycle.
      page.columnSawImpureSource[c] = (kinds[c] == COLUMN_KIND_NUMERIC_DOUBLE || kinds[c] == COLUMN_KIND_TIMESTAMP)
          && (flags & COLUMN_FLAG_PURE_DOUBLE_SOURCE) == 0;
    }
    return page;
  }

  /** Fail-closed validation shared by raw and segmented V0 decoders. */
  static void validateOrderMetadata(final int rowCount, final long firstRecordKey, final long lastRecordKey,
      final long[] recordKeys, final long[] orderExceptionBits) {
    if (rowCount < 0 || rowCount > MAX_ROWS || (rowCount > 0 && (recordKeys == null || recordKeys.length < rowCount))) {
      throw new IllegalStateException("invalid projection KEYS row shape");
    }
    final int words = (rowCount + 63) >>> 6;
    if (orderExceptionBits != null) {
      if (orderExceptionBits.length < words) {
        throw new IllegalStateException("truncated projection order-exception bitmap");
      }
      if (words > 0 && (rowCount & 63) != 0 && (orderExceptionBits[words - 1] & (-1L << (rowCount & 63))) != 0L) {
        throw new IllegalStateException("projection order-exception bitmap sets bits beyond rowCount");
      }
    }
    long expectedFirst = Long.MAX_VALUE;
    long expectedLast = Long.MIN_VALUE;
    long previousNormal = Long.MIN_VALUE;
    boolean sawException = false;
    for (int row = 0; row < rowCount; row++) {
      final long recordKey = recordKeys[row];
      if (recordKey < 0) {
        throw new IllegalStateException("projection KEYS contains a negative document node key");
      }
      final boolean exception =
          orderExceptionBits != null && (orderExceptionBits[row >>> 6] & (1L << (row & 63))) != 0L;
      if (exception) {
        sawException = true;
        continue;
      }
      if (recordKey <= previousNormal) {
        throw new IllegalStateException("projection normal routing backbone is not strictly increasing");
      }
      if (expectedFirst == Long.MAX_VALUE) {
        expectedFirst = recordKey;
      }
      expectedLast = recordKey;
      previousNormal = recordKey;
    }
    if (orderExceptionBits != null && !sawException) {
      throw new IllegalStateException("dense projection order bitmap contains no exceptions");
    }
    if (firstRecordKey != expectedFirst || lastRecordKey != expectedLast) {
      throw new IllegalStateException("projection normal fence does not match its KEYS rows");
    }
  }

  static void validateOrderLabels(final int rowCount, final byte[] bytes, final int[] offsets, final int byteLength) {
    if (byteLength < 0 || byteLength > MAX_ORDER_LABEL_BYTES || bytes == null || byteLength > bytes.length
        || offsets == null || offsets.length < rowCount + 1 || offsets[0] != 0 || offsets[rowCount] != byteLength) {
      throw new IllegalStateException("invalid projection Dewey order-label lane");
    }
    for (int row = 0; row < rowCount; row++) {
      final int start = offsets[row];
      final int end = offsets[row + 1];
      if (start < 0 || end <= start || end > byteLength) {
        throw new IllegalStateException("invalid projection Dewey order-label offset at row " + row);
      }
      if (row > 0 && compareOrderLabels(bytes, offsets[row - 1], start, bytes, start, end) >= 0) {
        throw new IllegalStateException("projection Dewey order labels are not strictly increasing");
      }
    }
  }

  static int compareOrderLabels(final byte[] left, final int leftStart, final int leftEnd, final byte[] right,
      final int rightStart, final int rightEnd) {
    final int length = Math.min(leftEnd - leftStart, rightEnd - rightStart);
    for (int index = 0; index < length; index++) {
      final int a = left[leftStart + index] & 0xFF;
      final int b = right[rightStart + index] & 0xFF;
      if (a != b) {
        return a - b;
      }
    }
    return Integer.compare(leftEnd - leftStart, rightEnd - rightStart);
  }

  private void installSyntheticOrderLabels(final int rows) {
    orderLabelBytes = new byte[Math.max(4096, rows * Integer.BYTES)];
    orderLabelOffsets = new int[MAX_ROWS + 1];
    orderLabelLength = 0;
    for (int row = 0; row < rows; row++) {
      appendSyntheticOrderLabel(row);
    }
  }

  private void appendSyntheticOrderLabel(final int row) {
    if (orderLabelOffsets == null) {
      orderLabelOffsets = new int[MAX_ROWS + 1];
    }
    ensureOrderLabelCapacity(Math.addExact(orderLabelLength, Integer.BYTES));
    orderLabelOffsets[row] = orderLabelLength;
    orderLabelBytes[orderLabelLength++] = (byte) (row >>> 24);
    orderLabelBytes[orderLabelLength++] = (byte) (row >>> 16);
    orderLabelBytes[orderLabelLength++] = (byte) (row >>> 8);
    orderLabelBytes[orderLabelLength++] = (byte) row;
    orderLabelOffsets[row + 1] = orderLabelLength;
  }

  private void ensureOrderLabelCapacity(final int required) {
    if (required > MAX_ORDER_LABEL_BYTES) {
      throw new IllegalStateException(
          "projection row group exceeds the bounded Dewey order-label lane of " + MAX_ORDER_LABEL_BYTES + " bytes");
    }
    if (orderLabelBytes == null) {
      orderLabelBytes = new byte[Math.max(4096, required)];
      return;
    }
    if (required <= orderLabelBytes.length) {
      return;
    }
    int capacity = orderLabelBytes.length;
    while (capacity < required) {
      capacity = Math.min(MAX_ORDER_LABEL_BYTES, Math.multiplyExact(capacity, 2));
    }
    orderLabelBytes = Arrays.copyOf(orderLabelBytes, capacity);
  }

  private void writeOrderLabels(final ByteArrayOutputStream out) {
    if (rowCount == 0 && (orderLabelBytes == null || orderLabelOffsets == null)) {
      orderLabelBytes = new byte[4096];
      orderLabelOffsets = new int[MAX_ROWS + 1];
      orderLabelLength = 0;
    }
    validateOrderLabels(rowCount, orderLabelBytes, orderLabelOffsets, orderLabelLength);
    final ByteBuffer offsets = ByteBuffer.allocate(Integer.BYTES * (rowCount + 2)).order(ByteOrder.LITTLE_ENDIAN);
    offsets.putInt(orderLabelLength);
    for (int row = 0; row <= rowCount; row++) {
      offsets.putInt(orderLabelOffsets[row]);
    }
    out.write(offsets.array(), 0, offsets.position());
    out.write(orderLabelBytes, 0, orderLabelLength);
  }

  /** Ensure the per-column primitive arrays are materialised. Idempotent. */
  private void ensureCapacity() {
    ensureCapacity(true);
    // Hydration sizes this bitmap to persisted rows; an append may cross its final word.
    if (orderExceptionBits != null && orderExceptionBits.length <= (rowCount >>> 6)) {
      orderExceptionBits = Arrays.copyOf(orderExceptionBits, (MAX_ROWS + 63) >>> 6);
    }
  }

  /**
   * Materialise row lanes, optionally including empty build-time dictionary storage. The raw
   * deserialiser supplies complete legacy dictionaries immediately afterwards and passes false, so it
   * does not allocate then discard a slab for every cold-opened scalar string column.
   */
  private void ensureCapacity(final boolean allocateBuilderDictionaries) {
    if (recordKeys == null) {
      recordKeys = new long[MAX_ROWS];
      if (orderLabelBytes == null) {
        orderLabelBytes = new byte[4096];
      }
      orderLabelOffsets = new int[MAX_ROWS + 1];
      for (int c = 0; c < columnCount; c++) {
        presenceCols[c] = new long[(MAX_ROWS + 63) >>> 6];
        switch (columnKinds[c]) {
          // STRING_GLOBAL rides the numeric lane: its cells are dictionary ids, stored and packed
          // exactly like any other integer column; the temporal kinds ride it as epochs.
          case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_STRING_GLOBAL,
              COLUMN_KIND_STRING_SEGMENT, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE ->
            numericCols[c] = new long[MAX_ROWS];
          case COLUMN_KIND_BOOLEAN -> booleanCols[c] = new long[(MAX_ROWS + 63) >>> 6];
          case COLUMN_KIND_STRING_DICT -> {
            stringDictIdCols[c] = new int[MAX_ROWS];
            if (allocateBuilderDictionaries) {
              stringDictSlabs[c] = new byte[INITIAL_STRING_SLAB_CAPACITY];
              stringDictOffsets[c] = new int[INITIAL_STRING_DICTIONARY_CAPACITY];
              stringDictLengths[c] = new int[INITIAL_STRING_DICTIONARY_CAPACITY];
            }
          }
          case COLUMN_KIND_STRING_SET -> {
            stringSetCountCols[c] = new int[MAX_ROWS];
            stringSetIdCols[c] = new int[MAX_ROWS]; // one element per row to start; grows
            if (allocateBuilderDictionaries) {
              stringDicts[c] = new byte[INITIAL_STRING_DICTIONARY_CAPACITY][];
            }
          }
          default -> throw new IllegalStateException("Unknown column kind " + columnKinds[c]);
        }
      }
    }
  }

  /**
   * Return this builder-owned page to its empty state without releasing its primitive working arrays.
   *
   * <p>
   * The builder calls this only after its synchronous borrowed-leaf callback returns successfully.
   * Numeric values, record keys, ids and set counts are overwrite-only, so advancing
   * {@link #rowCount} from zero makes their old tails unreachable and they need no clearing. The
   * presence and boolean lanes are OR-written and therefore clear the words that were live in the
   * preceding generation. Scalar dictionaries clear their live size/offset/length metadata while
   * retaining the page-owned slab capacity; legacy/set dictionaries clear live entry references.
   * Primitive indexes and an expanded string-set id run remain at their high-water marks.
   *
   * <p>
   * Package-private by design: callers outside {@link ProjectionIndexBuilder} do not own the page
   * exclusively and cannot prove that no borrowed accessor escaped.
   */
  void resetForBuilderReuse(final GlobalValueDictionaryEncoder[] dictionaries) {
    final int liveWordCount = (rowCount + 63) >>> 6;
    if (orderExceptionBits != null) {
      for (int word = 0; word < liveWordCount; word++) {
        orderExceptionBits[word] = 0L;
      }
    }
    hasOrderExceptions = false;
    for (int c = 0; c < columnCount; c++) {
      final long[] presence = presenceCols[c];
      if (presence != null) {
        for (int word = 0; word < liveWordCount; word++) {
          presence[word] = 0L;
        }
      }
      if (columnKinds[c] == COLUMN_KIND_BOOLEAN) {
        final long[] values = booleanCols[c];
        if (values != null) {
          for (int word = 0; word < liveWordCount; word++) {
            values[word] = 0L;
          }
        }
      }
      if (stringDictSlabs[c] != null) {
        // A compatibility view is detached entry-by-entry. Drop only the page's reference to it;
        // mutating an array a caller retained would violate the accessor's ownership contract.
        stringDicts[c] = null;
        final int liveEntries = stringDictSizes[c];
        for (int entry = 0; entry < liveEntries; entry++) {
          stringDictOffsets[c][entry] = 0;
          stringDictLengths[c][entry] = 0;
        }
        stringDictSizes[c] = 0;
        stringDictSlabLengths[c] = 0;
        if (stringDictSlabs[c].length > MAX_RETAINED_STRING_SLAB_CAPACITY) {
          stringDictSlabs[c] = new byte[INITIAL_STRING_SLAB_CAPACITY];
        }
        // Retain the high-water arrays, but let each new page generation earn the hash path from
        // its own cardinality. A high-cardinality outlier must not make later tiny dictionaries
        // hash every value or clear a large table merely because the capacity exists.
        stringDictHashActive[c] = false;
      } else {
        final byte[][] dictionary = stringDicts[c];
        if (dictionary != null) {
          int entry = 0;
          while (entry < dictionary.length && dictionary[entry] != null) {
            dictionary[entry++] = null;
          }
        }
      }
      stringSetLen[c] = 0;
      columnUnrepresentable[c] = false;
      columnNonIntegral[c] = false;
      columnSawImpureSource[c] = false;
      columnMin[c] = Long.MAX_VALUE;
      columnMax[c] = Long.MIN_VALUE;
    }
    rowCount = 0;
    orderLabelLength = 0;
    if (orderLabelOffsets != null) {
      orderLabelOffsets[0] = 0;
    }
    firstRecordKey = Long.MAX_VALUE;
    lastRecordKey = Long.MIN_VALUE;
    globalDicts = dictionaries;
  }

  /**
   * Append one record projection where every field is present with a clean representable value — the
   * historical dense-data entry point, kept for benches/tests that construct synthetic leaves.
   *
   * @return {@code true} if the row was appended, {@code false} if the page is already at
   *         {@link #MAX_ROWS} capacity (caller opens a fresh leaf and retries).
   */
  public boolean appendRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String[] stringValues) {
    return appendRow(recordKey, longValues, boolValues, stringValues, null, null, null);
  }

  /**
   * Append one record projection. The three value arrays are index-aligned with the page's column
   * kinds: {@code longValues[c]} populated iff kind is NUMERIC_LONG, {@code boolValues[c]} iff
   * BOOLEAN, {@code stringValues[c]} iff STRING_DICT. Mismatches throw — the builder is trusted to
   * extract per the IndexDef's declared types.
   *
   * <p>
   * {@code present[c]} marks whether the projected field EXISTS on this record ({@code null} = all
   * present); {@code unrepresentable[c]} marks a present field whose value the column kind cannot
   * hold (JSON null, nested object/array, kind mismatch — {@code null} = none). Unrepresentable cells
   * keep their default value slot but poison the column for value-exact consumers via
   * {@link #columnUnrepresentable(int)}. Zone maps only fold in present, representable values so an
   * all-missing leaf stays prunable.
   *
   * @return {@code true} if the row was appended, {@code false} if the page is already at
   *         {@link #MAX_ROWS} capacity (caller opens a fresh leaf and retries).
   */
  public boolean appendRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String[] stringValues, final boolean[] present, final boolean[] unrepresentable) {
    return appendRow(recordKey, longValues, boolValues, stringValues, present, unrepresentable, null);
  }

  /**
   * Variant additionally carrying per-column integrality provenance: {@code nonIntegral[c]} marks
   * that this row's NUMERIC_LONG cell {@code c} was truncated from a non-integral number
   * ({@code null} = every numeric cell exact). The flag is sticky per column for the lifetime of the
   * leaf and is persisted in the presence tail so value-exact consumers can keep serving the column
   * after a close/re-open.
   */
  public boolean appendRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String[] stringValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral) {
    return appendRow(recordKey, longValues, boolValues, stringValues, present, unrepresentable, nonIntegral, null);
  }

  /**
   * Variant additionally carrying kind-specific source provenance: {@code nonDoubleSource[c]} marks a
   * NUMERIC_DOUBLE source other than {@code Double}, or a TIMESTAMP source lacking canonical UTC
   * provenance. Passing {@code null} poisons purity for either kind touched by a present cell; only
   * the extractor may make a positive provenance assertion. Missing cells do not affect purity. An
   * unrepresentable cell still carries source provenance when extraction established it; retaining
   * that negative evidence keeps the persisted flag truthful even if a future serving gate reasons
   * about provenance independently of the unrepresentable flag.
   */
  public boolean appendRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String[] stringValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    return appendRow(recordKey, longValues, boolValues, stringValues, null, present, unrepresentable, nonIntegral,
        nonDoubleSource);
  }

  /**
   * Append one row, including the elements of any {@link #COLUMN_KIND_STRING_SET} column.
   *
   * @param stringSetValues per column, the row's set elements; {@code null} for none
   */
  public boolean appendRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String[] stringValues, final String @Nullable [][] stringSetValues, final boolean[] present,
      final boolean[] unrepresentable, final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    return appendRowInternal(recordKey, longValues, boolValues, stringValues, null, null, stringSetValues, present,
        unrepresentable, nonIntegral, nonDoubleSource, false);
  }

  /**
   * Extractor-only scalar-string lane that preserves already-decoded semantic UTF-8 bytes.
   *
   * <p>
   * All scalar arrays are borrowed for this synchronous call. A local dictionary appends only a
   * newly-distinct live slice to its page-owned slab; duplicates are compared in place and retain
   * nothing. A global dictionary already copies newly-interned values into its arena. Returning
   * {@code false} does not inspect the arrays, so the caller may retry the same row on a fresh leaf.
   *
   * <p>
   * {@code stringSetValues} deliberately remains the legacy String lane. Set element order,
   * duplicates, null skipping and empty-set representation are therefore unchanged.
   */
  boolean appendExtractedUtf8Row(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final String @Nullable [][] stringSetValues, final boolean[] present,
      final boolean[] unrepresentable, final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    return appendExtractedUtf8Row(recordKey, longValues, boolValues, stringUtf8Values, null, stringSetValues, present,
        unrepresentable, nonIntegral, nonDoubleSource);
  }

  /**
   * Slice-aware form used by the extractor's grow-only per-column buffers. A {@code null} lengths
   * array means every scalar's full byte array is live (the compatibility form above).
   */
  boolean appendExtractedUtf8Row(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    return appendExtractedUtf8Row(recordKey, longValues, boolValues, stringUtf8Values, stringUtf8Lengths,
        stringSetValues, present, unrepresentable, nonIntegral, nonDoubleSource, false);
  }

  /** Extractor append carrying the row's persisted sparse-order classification. */
  boolean appendExtractedUtf8Row(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource, final boolean orderException) {
    if (rowCount == MAX_ROWS) {
      return false;
    }
    if (stringUtf8Values == null) {
      throw new IllegalArgumentException("stringUtf8Values must not be null");
    }
    validateExtractedUtf8Row(longValues, boolValues, stringUtf8Values, stringUtf8Lengths, stringSetValues, present,
        unrepresentable, nonIntegral, nonDoubleSource);
    return appendRowInternal(recordKey, longValues, boolValues, null, stringUtf8Values, stringUtf8Lengths,
        stringSetValues, present, unrepresentable, nonIntegral, nonDoubleSource, orderException);
  }

  boolean appendExtractedUtf8Row(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource, final boolean orderException,
      final byte[] orderLabel) {
    if (!canAppendOrderLabel(orderLabel)) {
      return false;
    }
    final boolean appended = appendExtractedUtf8Row(recordKey, longValues, boolValues, stringUtf8Values,
        stringUtf8Lengths, stringSetValues, present, unrepresentable, nonIntegral, nonDoubleSource, orderException);
    if (!appended) {
      throw new IllegalStateException("projection order-label preflight admitted a full row group");
    }
    replaceLastOrderLabel(orderLabel);
    return true;
  }

  /**
   * Append one open-row-group tail row ({@link ProjectionOpenRowGroupTail}): the writer's captured
   * inputs of {@link #appendExtractedUtf8Row} with every STRING_GLOBAL id already resolved in
   * {@code longValues}. Writer and readers replay the same rows through this one method, so the
   * merged page — and its encoding — is identical on both sides.
   */
  boolean appendTailRow(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource, final boolean orderException,
      final byte[] orderLabel) {
    if (longValues == null || boolValues == null || stringUtf8Values == null || present == null
        || unrepresentable == null || nonIntegral == null || nonDoubleSource == null) {
      throw new IllegalArgumentException("tail rows carry every per-column lane");
    }
    if (longValues.length < columnCount || boolValues.length < columnCount || stringUtf8Values.length < columnCount
        || present.length < columnCount || unrepresentable.length < columnCount || nonIntegral.length < columnCount
        || nonDoubleSource.length < columnCount || (stringUtf8Lengths != null && stringUtf8Lengths.length < columnCount)
        || (stringSetValues != null && stringSetValues.length < columnCount)) {
      throw new IllegalArgumentException("tail row lanes must cover " + columnCount + " columns");
    }
    if (!canAppendOrderLabel(orderLabel)) {
      return false;
    }
    final boolean appended =
        appendRowInternal(recordKey, longValues, boolValues, null, stringUtf8Values, stringUtf8Lengths, stringSetValues,
            present, unrepresentable, nonIntegral, nonDoubleSource, orderException, true);
    if (!appended) {
      throw new IllegalStateException("projection order-label preflight admitted a full row group");
    }
    replaceLastOrderLabel(orderLabel);
    return true;
  }

  /**
   * Row-witness rule: every present cell of the column was extracted without a witness.
   *
   * @see #rowWitnessRule
   */
  static final byte ROW_WITNESS_NONE = 0;

  /** Row-witness rule: the column's flags name no row; its cells must be read from the document. */
  static final byte ROW_WITNESS_UNKNOWN = 1;

  /**
   * Row-witness rule of a TIMESTAMP column whose every present cell is a canonical Z-suffixed UTC
   * value: each one raised the lexical unrepresentable flag and none lacked UTC provenance.
   */
  static final byte ROW_WITNESS_LEXICAL_UTC = 2;

  /**
   * Row-witness rule of a TIMESTAMP column without a Z-suffixed cell: every present cell lacked UTC
   * provenance and none raised the lexical flag.
   */
  static final byte ROW_WITNESS_NO_UTC = 3;

  /**
   * Row-witness rule of a NUMERIC_DOUBLE column that saw a cell without {@code Double} source typing.
   * The flag names no row, but it is the only thing such a cell changes: the cells can be carried
   * over by value, and the page they are carried into needs one of them proven impure before it may
   * raise the flag itself (see {@link #markImpureSource}).
   */
  static final byte ROW_WITNESS_SOME_IMPURE = 4;

  /**
   * How the row-local witnesses of a column can be recovered from its persisted sticky flags.
   *
   * <p>
   * A row group keeps "a present cell was unrepresentable", "a cell was truncated from a non-integral
   * number" (for a double column: converted lossily) and "a cell lacked double / canonical UTC
   * provenance" as one flag per column, not per row. Extraction decides each of them per cell, so a
   * row can be carried into another page without consulting the document only when the flags pin
   * every present cell down:
   * </p>
   * <ul>
   * <li>no flag raised: no cell raised one;</li>
   * <li>a TIMESTAMP column: a present cell either is a Z-suffixed UTC value from year 1 on, which
   * raises the lexical flag and keeps UTC provenance, or is a canonical value without the suffix,
   * which does the opposite, or is poisoned or a Z-suffixed year-zero value, which does both. A
   * column that raised exactly one of the two flags therefore raised it for every present cell;</li>
   * <li>a NUMERIC_DOUBLE column whose only raised flag is the missing purity bit: see
   * {@link #ROW_WITNESS_SOME_IMPURE};</li>
   * <li>anything else names no row ({@link #ROW_WITNESS_UNKNOWN}): a present cell may be a real value
   * or a stored default. A {@link #COLUMN_KIND_STRING_SEGMENT} column is reported the same way,
   * because no append path takes its segment-scoped ids.</li>
   * </ul>
   *
   * @param kind the column kind
   * @param flags the column's persisted flag byte
   * @return one of the {@code ROW_WITNESS_*} rules
   */
  static byte rowWitnessRule(final byte kind, final byte flags) {
    final boolean unrepresentable = (flags & COLUMN_FLAG_UNREPRESENTABLE) != 0;
    final boolean nonIntegral = (flags & COLUMN_FLAG_NON_INTEGRAL) != 0;
    final boolean pure = (flags & COLUMN_FLAG_PURE_DOUBLE_SOURCE) != 0;
    if (nonIntegral) {
      return ROW_WITNESS_UNKNOWN;
    }
    return switch (kind) {
      case COLUMN_KIND_TIMESTAMP -> unrepresentable
          ? pure
              ? ROW_WITNESS_LEXICAL_UTC
              : ROW_WITNESS_UNKNOWN
          : pure
              ? ROW_WITNESS_NONE
              : ROW_WITNESS_NO_UTC;
      case COLUMN_KIND_NUMERIC_DOUBLE -> unrepresentable
          ? ROW_WITNESS_UNKNOWN
          : pure
              ? ROW_WITNESS_NONE
              : ROW_WITNESS_SOME_IMPURE;
      // Segment-scoped ids are minted by a load-time build only; no append path takes them, so no
      // row of such a column is carried over either.
      case COLUMN_KIND_STRING_SEGMENT -> ROW_WITNESS_UNKNOWN;
      default -> unrepresentable
          ? ROW_WITNESS_UNKNOWN
          : ROW_WITNESS_NONE;
    };
  }

  /** {@link #rowWitnessRule} of {@code column} as this page holds it. */
  byte rowWitnessRule(final int column) {
    checkColumn(column);
    return rowWitnessRule(columnKinds[column], columnFlagsByte(column));
  }

  /** Whether no column's rule is {@link #ROW_WITNESS_UNKNOWN}, so whole rows can be carried over. */
  boolean rowWitnessesKnown() {
    for (int c = 0; c < columnCount; c++) {
      if (rowWitnessRule(columnKinds[c], columnFlagsByte(c)) == ROW_WITNESS_UNKNOWN) {
        return false;
      }
    }
    return true;
  }

  /**
   * Record that a cell carried into {@code column} by value lacked {@code Double} source typing: the
   * caller proved it by extracting that cell. Only meaningful for {@link #ROW_WITNESS_SOME_IMPURE}.
   */
  void markImpureSource(final int column) {
    checkColumn(column);
    if (columnKinds[column] != COLUMN_KIND_NUMERIC_DOUBLE) {
      throw new IllegalArgumentException("column " + column + " is not a double column");
    }
    columnSawImpureSource[column] = true;
  }

  /**
   * Open a copier that appends rows of {@code source} to this page.
   *
   * @param source a decoded page of the same column kinds for which {@link #rowWitnessesKnown} holds
   * @return the copier; valid while neither page is reset
   */
  RowCopier copierFrom(final ProjectionIndexRowGroupPage source) {
    return new RowCopier(Objects.requireNonNull(source, "source"));
  }

  /**
   * Appends rows of an already decoded page to this page with exactly the effect of re-extracting
   * them from the document and appending the extraction.
   *
   * <p>
   * Maintenance uses it for the rows of a touched row group that the commit did not change: the
   * persisted row is the row, so reading its record again costs a document walk per row for nothing.
   * The equivalence rests on three facts. The source page pins every row-local witness down
   * ({@link #rowWitnessesKnown}), so each cell is appended with the witnesses an extraction would
   * report. A cell that is absent is written as the extractor leaves it (zero, {@code false}, the
   * empty string, no set element) rather than as the source page happens to hold it, so the copy
   * never depends on a decoder's filler value. And dictionary ids are assigned in first-appearance
   * order as by an extraction, because every string goes through the same interning entry point; the
   * per-column memo only skips the lookup of a source entry this copier has already interned.
   * </p>
   *
   * <p>
   * One witness is not decided here: a {@link #ROW_WITNESS_SOME_IMPURE} column. Its cells are carried
   * over without raising this page's flag, and {@link #awaitsImpureWitness} reports the column until
   * an extracted row or {@link #markImpureSource} raises it.
   * </p>
   */
  final class RowCopier {
    private final ProjectionIndexRowGroupPage source;
    private final byte[] rules;
    /** Per column: whether a present cell of a {@link #ROW_WITNESS_SOME_IMPURE} column was carried. */
    private final boolean[] carriedSomeImpure;
    /** Per column: destination dictionary id of each source dictionary entry, {@code -1} if unset. */
    private final int[] @Nullable [] dictionaryIdMemo;
    /** Per STRING_SET column: start of each source row's run in the flat element lane. */
    private final int[] @Nullable [] setRowStarts;
    private byte[] scratch = EMPTY_UTF8;

    private RowCopier(final ProjectionIndexRowGroupPage source) {
      if (source == ProjectionIndexRowGroupPage.this) {
        throw new IllegalArgumentException("a projection page cannot copy rows from itself");
      }
      if (source.columnCount != columnCount) {
        throw new IllegalArgumentException(
            "projection row copy needs " + columnCount + " columns, source has " + source.columnCount);
      }
      rules = new byte[columnCount];
      for (int c = 0; c < columnCount; c++) {
        if (source.columnKinds[c] != columnKinds[c]) {
          throw new IllegalArgumentException("projection row copy column " + c + " kind " + source.columnKinds[c]
              + " does not match destination kind " + columnKinds[c]);
        }
        rules[c] = source.rowWitnessRule(c);
        if (rules[c] == ROW_WITNESS_UNKNOWN) {
          throw new IllegalArgumentException("projection row copy source column " + c + " names no witness row");
        }
      }
      this.source = source;
      carriedSomeImpure = new boolean[columnCount];
      dictionaryIdMemo = new int[columnCount][];
      setRowStarts = new int[columnCount][];
    }

    /**
     * Whether {@code column} is a double column of which this copier carried a present cell that may
     * have lacked {@code Double} source typing, while the page has not seen an impure cell yet.
     */
    boolean awaitsImpureWitness(final int column) {
      return carriedSomeImpure[column] && !columnSawImpureSource[column];
    }

    /**
     * Append source row {@code sourceRow}.
     *
     * @return {@code false} when this page is full or cannot take {@code orderLabel}; nothing was
     *         appended in that case
     */
    boolean append(final int sourceRow, final boolean orderException, final byte[] orderLabel) {
      if (sourceRow < 0 || sourceRow >= source.rowCount) {
        throw new IndexOutOfBoundsException("projection source row out of range: " + sourceRow);
      }
      if (rowCount == MAX_ROWS || !canAppendOrderLabel(orderLabel)) {
        return false;
      }
      ensureCapacity();
      final int row = rowCount;
      final long recordKey = source.recordKeys[sourceRow];
      recordKeys[row] = recordKey;
      appendSyntheticOrderLabel(row);
      if (orderException) {
        if (orderExceptionBits == null) {
          orderExceptionBits = new long[(MAX_ROWS + 63) >>> 6];
        }
        hasOrderExceptions = true;
        orderExceptionBits[row >>> 6] |= 1L << (row & 63);
      } else {
        if (recordKey < firstRecordKey) {
          firstRecordKey = recordKey;
        }
        if (recordKey > lastRecordKey) {
          lastRecordKey = recordKey;
        }
      }
      final long sourceBit = 1L << (sourceRow & 63);
      final int sourceWord = sourceRow >>> 6;
      for (int c = 0; c < columnCount; c++) {
        final boolean present = (source.presenceCols[c][sourceWord] & sourceBit) != 0;
        boolean clean = present;
        if (present) {
          presenceCols[c][row >>> 6] |= 1L << (row & 63);
          switch (rules[c]) {
            case ROW_WITNESS_LEXICAL_UTC -> {
              columnUnrepresentable[c] = true;
              clean = false;
            }
            case ROW_WITNESS_NO_UTC -> columnSawImpureSource[c] = true;
            case ROW_WITNESS_SOME_IMPURE -> carriedSomeImpure[c] = true;
            default -> {
              // ROW_WITNESS_NONE: the cell raised nothing.
            }
          }
        }
        switch (columnKinds[c]) {
          case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE,
              COLUMN_KIND_STRING_GLOBAL -> {
            // A Z-suffixed timestamp keeps its epoch beside the lexical flag. A STRING_GLOBAL cell
            // holds its resolved resource-wide id; an absent one holds id 0.
            final long v = present
                ? source.numericCols[c][sourceRow]
                : 0L;
            numericCols[c][row] = v;
            if (clean) {
              if (v < columnMin[c]) {
                columnMin[c] = v;
              }
              if (v > columnMax[c]) {
                columnMax[c] = v;
              }
            }
          }
          case COLUMN_KIND_BOOLEAN -> {
            if (present && (source.booleanCols[c][sourceWord] & sourceBit) != 0) {
              booleanCols[c][row >>> 6] |= 1L << (row & 63);
            }
          }
          case COLUMN_KIND_STRING_DICT -> stringDictIdCols[c][row] = present
              ? internSourceEntry(c, source.stringDictIdCols[c][sourceRow], true)
              : appendBorrowedStringUtf8(c, EMPTY_UTF8, 0);
          case COLUMN_KIND_STRING_SET -> {
            final int n = present
                ? source.stringSetCountCols[c][sourceRow]
                : 0;
            if (n > 0) {
              final int start = setRowStart(c, sourceRow);
              final int[] sourceIds = source.stringSetIdCols[c];
              for (int i = 0; i < n; i++) {
                appendSetElement(c, internSourceEntry(c, sourceIds[start + i], false));
              }
            }
            stringSetCountCols[c][row] = n;
          }
          default -> throw new IllegalStateException("Unknown column kind " + columnKinds[c]);
        }
      }
      rowCount++;
      replaceLastOrderLabel(orderLabel);
      return true;
    }

    private int setRowStart(final int c, final int sourceRow) {
      int[] starts = setRowStarts[c];
      if (starts == null) {
        final int[] counts = source.stringSetCountCols[c];
        starts = new int[source.rowCount];
        int at = 0;
        for (int r = 0; r < starts.length; r++) {
          starts[r] = at;
          at += counts[r];
        }
        setRowStarts[c] = starts;
      }
      return starts[sourceRow];
    }

    private int internSourceEntry(final int c, final int sourceId, final boolean scalar) {
      int[] memo = dictionaryIdMemo[c];
      if (memo == null) {
        memo = new int[Math.max(1, source.stringDictionarySize(c))];
        Arrays.fill(memo, -1);
        dictionaryIdMemo[c] = memo;
      }
      final int known = memo[sourceId];
      if (known >= 0) {
        return known;
      }
      final byte[] backing = source.stringDictionaryEntryBacking(c, sourceId);
      final int offset = source.stringDictionaryEntryOffset(c, sourceId);
      final int length = source.stringDictionaryEntryLength(c, sourceId);
      final int id;
      if (scalar) {
        id = appendBorrowedStringUtf8(c, borrowed(backing, offset, length), length);
      } else {
        // A set column's dictionary retains the array it is handed, exactly as on the extraction
        // path, so it gets its own copy.
        id = appendStringUtf8(c, Arrays.copyOfRange(backing, offset, offset + length), length, false);
      }
      memo[sourceId] = id;
      return id;
    }

    /** The interning entry points read from offset zero; a slab entry is staged in a reused scratch. */
    private byte[] borrowed(final byte[] backing, final int offset, final int length) {
      if (offset == 0) {
        return backing;
      }
      if (scratch.length < length) {
        scratch = new byte[Math.max(length, scratch.length << 1)];
      }
      System.arraycopy(backing, offset, scratch, 0, length);
      return scratch;
    }
  }

  /**
   * {@link #rowWitnessRule} of a decoded column slice, or {@link #ROW_WITNESS_UNKNOWN} when
   * {@link #appendSingleColumnRowFromSlice} cannot take the kind's cells from a slice by value.
   */
  static byte sliceRowWitnessRule(final byte kind, final ProjectionColumnStore.ColumnSlice slice) {
    final boolean byValue = switch (kind) {
      case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE,
          COLUMN_KIND_STRING_GLOBAL ->
        slice.hasNumericLane();
      case COLUMN_KIND_BOOLEAN -> slice.boolWords() != null;
      case COLUMN_KIND_STRING_DICT ->
        slice.hasStringDictIds() && slice.dictBytes() != null && slice.dictOffsets() != null;
      case COLUMN_KIND_STRING_SET -> slice.setCounts() != null && slice.hasStringDictIds() && slice.dictBytes() != null
          && slice.dictOffsets() != null;
      default -> false;
    };
    return byValue
        ? rowWitnessRule(kind, slice.flags())
        : ROW_WITNESS_UNKNOWN;
  }

  /**
   * Append row {@code sliceRow} of a decoded column slice to this one-column page, with exactly the
   * effect of extracting that cell from the document and appending it through
   * {@link #appendExtractedSingleColumnRow}. An absent cell is written as the extractor leaves it,
   * not as the slice holds it. A {@link #ROW_WITNESS_SOME_IMPURE} cell is carried without raising the
   * purity flag; the caller settles it through {@link #markImpureSource}.
   *
   * @param rule the slice's {@link #sliceRowWitnessRule}, not {@link #ROW_WITNESS_UNKNOWN}
   * @param sliceDictIds the slice's dense dictionary ids for a STRING_DICT column (one per row) or a
   *        STRING_SET column (the flat element lane), else {@code null}
   * @param dictionaryIdMemo for those two kinds, one slot per slice dictionary entry holding the id
   *        this page gave it, {@code -1} while unset; else {@code null}
   * @param sliceSetRowStart for a STRING_SET column, where the row's run starts in the element lane
   * @return {@code false} when this page is full
   */
  // Sonar S3776: a hot loop kept as one compiled unit. Splitting it changes what the compiler inlines
  // and holds in registers.
  @SuppressWarnings("java:S3776")
  boolean appendSingleColumnRowFromSlice(final long recordKey, final ProjectionColumnStore.ColumnSlice slice,
      final int sliceRow, final byte rule, final int @Nullable [] sliceDictIds, final int @Nullable [] dictionaryIdMemo,
      final int sliceSetRowStart) {
    if (columnCount != 1) {
      throw new IllegalStateException("single-column append requires a one-column page, got " + columnCount);
    }
    if (rule == ROW_WITNESS_UNKNOWN) {
      throw new IllegalArgumentException("a slice that names no witness row cannot be carried over");
    }
    if (sliceRow < 0 || sliceRow >= slice.rowCount()) {
      throw new IndexOutOfBoundsException("projection slice row out of range: " + sliceRow);
    }
    if (rowCount == MAX_ROWS) {
      return false;
    }
    final byte kind = columnKinds[0];
    ensureCapacity();
    final int row = rowCount;
    recordKeys[row] = recordKey;
    appendSyntheticOrderLabel(row);
    firstRecordKey = Math.min(firstRecordKey, recordKey);
    lastRecordKey = Math.max(lastRecordKey, recordKey);
    final boolean present = (slice.presenceWords()[sliceRow >>> 6] & (1L << (sliceRow & 63))) != 0;
    boolean clean = present;
    if (present) {
      presenceCols[0][row >>> 6] |= 1L << (row & 63);
      if (rule == ROW_WITNESS_LEXICAL_UTC) {
        columnUnrepresentable[0] = true;
        clean = false;
      } else if (rule == ROW_WITNESS_NO_UTC) {
        columnSawImpureSource[0] = true;
      }
    }
    switch (kind) {
      case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE,
          COLUMN_KIND_STRING_GLOBAL -> {
        // A Z-suffixed timestamp keeps its epoch beside the lexical flag. A STRING_GLOBAL cell holds
        // its resolved resource-wide id; an absent one holds id 0.
        // One cell of one row: read the heap array when the slice has one, else the slab lane in
        // place.
        final long v;
        if (!present) {
          v = 0L;
        } else {
          final long[] heapValues = slice.numericValues();
          v = heapValues != null
              ? heapValues[sliceRow]
              : Objects.requireNonNull(slice.lane()).get(sliceRow);
        }
        numericCols[0][row] = v;
        if (clean) {
          columnMin[0] = Math.min(columnMin[0], v);
          columnMax[0] = Math.max(columnMax[0], v);
        }
      }
      case COLUMN_KIND_BOOLEAN -> {
        if (present && (Objects.requireNonNull(slice.boolWords())[sliceRow >>> 6] & (1L << (sliceRow & 63))) != 0) {
          booleanCols[0][row >>> 6] |= 1L << (row & 63);
        }
      }
      case COLUMN_KIND_STRING_DICT -> stringDictIdCols[0][row] = present
          ? internSliceEntry(slice, Objects.requireNonNull(sliceDictIds)[sliceRow],
              Objects.requireNonNull(dictionaryIdMemo), true)
          : appendBorrowedStringUtf8(0, EMPTY_UTF8, 0);
      case COLUMN_KIND_STRING_SET -> {
        final int n = present
            ? Objects.requireNonNull(slice.setCounts())[sliceRow]
            : 0;
        for (int i = 0; i < n; i++) {
          appendSetElement(0, internSliceEntry(slice, Objects.requireNonNull(sliceDictIds)[sliceSetRowStart + i],
              Objects.requireNonNull(dictionaryIdMemo), false));
        }
        stringSetCountCols[0][row] = n;
      }
      default -> throw new IllegalStateException("column kind " + kind + " cannot be copied from a slice");
    }
    rowCount++;
    return true;
  }

  /**
   * Intern one dictionary entry of a decoded slice into this one-column page's dictionary. A miss
   * happens once per distinct value of the row group, so staging the entry costs one small array per
   * dictionary entry: the interning entry points read from offset zero, and a set column's dictionary
   * retains the array it is handed, exactly as on the extraction path.
   */
  private int internSliceEntry(final ProjectionColumnStore.ColumnSlice slice, final int sliceId, final int[] memo,
      final boolean scalar) {
    final int known = memo[sliceId];
    if (known >= 0) {
      return known;
    }
    final int offset = slice.dictOffset(sliceId);
    final int length = slice.dictLength(sliceId);
    final byte[] bytes = Objects.requireNonNull(slice.dictBytes());
    final int id = scalar
        ? appendBorrowedStringUtf8(0, offset == 0
            ? bytes
            : Arrays.copyOfRange(bytes, offset, offset + length), length)
        : appendStringUtf8(0, Arrays.copyOfRange(bytes, offset, offset + length), length, false);
    memo[sliceId] = id;
    return id;
  }

  /**
   * Whether the first {@code rows} rows of this page and of {@code other} hold the same content:
   * record keys, order labels and exceptions, presence, and every column value (strings by content,
   * not by dictionary id). Page-level sticky flags are not compared. The open-row-group tail path
   * uses this to prove that a maintenance rewrite is a pure append over the persisted rows.
   */
  boolean rowsEqualPrefix(final @Nullable ProjectionIndexRowGroupPage other, final int rows) {
    if (other == null || rows < 0 || rows > rowCount || rows > other.rowCount || columnCount != other.columnCount
        || !Arrays.equals(columnKinds, other.columnKinds)) {
      return false;
    }
    for (int row = 0; row < rows; row++) {
      if (recordKeys[row] != other.recordKeys[row] || orderExceptionAt(row) != other.orderExceptionAt(row)) {
        return false;
      }
      if (compareOrderLabels(orderLabelBytes, orderLabelOffsets[row], orderLabelOffsets[row + 1], other.orderLabelBytes,
          other.orderLabelOffsets[row], other.orderLabelOffsets[row + 1]) != 0) {
        return false;
      }
    }
    for (int c = 0; c < columnCount; c++) {
      for (int row = 0; row < rows; row++) {
        final boolean present = (presenceCols[c][row >>> 6] & (1L << (row & 63))) != 0;
        if (present != ((other.presenceCols[c][row >>> 6] & (1L << (row & 63))) != 0)) {
          return false;
        }
      }
      switch (columnKinds[c]) {
        case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE,
            COLUMN_KIND_STRING_GLOBAL, COLUMN_KIND_STRING_SEGMENT -> {
          if (!Arrays.equals(numericCols[c], 0, rows, other.numericCols[c], 0, rows)) {
            return false;
          }
        }
        case COLUMN_KIND_BOOLEAN -> {
          for (int row = 0; row < rows; row++) {
            if (((booleanCols[c][row >>> 6] >>> (row & 63)) & 1L) != ((other.booleanCols[c][row >>> 6] >>> (row & 63))
                & 1L)) {
              return false;
            }
          }
        }
        case COLUMN_KIND_STRING_DICT -> {
          for (int row = 0; row < rows; row++) {
            if (!dictionaryEntriesEqual(c, stringDictIdCols[c][row], other, other.stringDictIdCols[c][row])) {
              return false;
            }
          }
        }
        case COLUMN_KIND_STRING_SET -> {
          int mine = 0;
          int theirs = 0;
          for (int row = 0; row < rows; row++) {
            final int count = stringSetCountCols[c][row];
            if (count != other.stringSetCountCols[c][row]) {
              return false;
            }
            for (int e = 0; e < count; e++) {
              if (!dictionaryEntriesEqual(c, stringSetIdCols[c][mine + e], other,
                  other.stringSetIdCols[c][theirs + e])) {
                return false;
              }
            }
            mine += count;
            theirs += count;
          }
        }
        default -> throw new IllegalStateException("Unknown column kind " + columnKinds[c]);
      }
    }
    return true;
  }

  private boolean dictionaryEntriesEqual(final int c, final int dictId, final ProjectionIndexRowGroupPage other,
      final int otherDictId) {
    final int length = stringDictionaryEntryLength(c, dictId);
    if (length != other.stringDictionaryEntryLength(c, otherDictId)) {
      return false;
    }
    final byte[] mine = stringDictionaryEntryBacking(c, dictId);
    final int myOffset = stringDictionaryEntryOffset(c, dictId);
    final byte[] theirs = other.stringDictionaryEntryBacking(c, otherDictId);
    final int theirOffset = other.stringDictionaryEntryOffset(c, otherDictId);
    return Arrays.equals(mine, myOffset, myOffset + length, theirs, theirOffset, theirOffset + length);
  }

  /**
   * Append one extracted value to a one-column maintenance page.
   *
   * <p>
   * This is deliberately scalar-shaped instead of accepting the extractor's projection-width arrays.
   * A narrow update constructs one such page per dirty column, so {@link #ensureCapacity()} allocates
   * exactly one value lane and one presence lane rather than allocating {@code MAX_ROWS} cells for
   * every untouched projection column.
   * </p>
   */
  boolean appendExtractedSingleColumnRow(final long recordKey, final long longValue, final boolean boolValue,
      final byte[] stringUtf8Value, final int stringUtf8Length, final String[] stringSetValues,
      final int stringSetLength, final boolean present, final boolean unrepresentable, final boolean nonIntegral,
      final boolean nonDoubleSource) {
    if (columnCount != 1) {
      throw new IllegalStateException("single-column append requires a one-column page, got " + columnCount);
    }
    if (rowCount == MAX_ROWS) {
      return false;
    }
    if (stringSetLength < 0 || (stringSetValues != null && stringSetLength > stringSetValues.length)) {
      throw new IllegalArgumentException("invalid extracted string-set length " + stringSetLength);
    }
    final byte kind = columnKinds[0];
    final boolean clean = present && !unrepresentable;
    if ((kind == COLUMN_KIND_STRING_DICT || kind == COLUMN_KIND_STRING_GLOBAL) && clean
        && (stringUtf8Value == null || stringUtf8Length < 0 || stringUtf8Length > stringUtf8Value.length)) {
      throw new IllegalArgumentException("clean extracted string cell has no valid UTF-8 slice");
    }
    if (kind == COLUMN_KIND_STRING_GLOBAL && clean
        && (globalDicts == null || globalDicts.length == 0 || globalDicts[0] == null)) {
      throw new IllegalStateException("single STRING_GLOBAL column has no value dictionary attached");
    }

    ensureCapacity();
    final int row = rowCount;
    recordKeys[row] = recordKey;
    appendSyntheticOrderLabel(row);
    firstRecordKey = Math.min(firstRecordKey, recordKey);
    lastRecordKey = Math.max(lastRecordKey, recordKey);
    if (present) {
      presenceCols[0][row >>> 6] |= 1L << (row & 63);
    }
    columnUnrepresentable[0] |= unrepresentable;
    columnNonIntegral[0] |= nonIntegral;
    if (present && (kind == COLUMN_KIND_NUMERIC_DOUBLE || kind == COLUMN_KIND_TIMESTAMP) && nonDoubleSource) {
      columnSawImpureSource[0] = true;
    }

    switch (kind) {
      case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE -> {
        numericCols[0][row] = longValue;
        if (clean) {
          columnMin[0] = Math.min(columnMin[0], longValue);
          columnMax[0] = Math.max(columnMax[0], longValue);
        }
      }
      case COLUMN_KIND_STRING_GLOBAL -> {
        final long id = clean
            ? internGlobalUtf8(0, stringUtf8Value, stringUtf8Length)
            : 0L;
        numericCols[0][row] = id;
        if (clean) {
          columnMin[0] = Math.min(columnMin[0], id);
          columnMax[0] = Math.max(columnMax[0], id);
        }
      }
      case COLUMN_KIND_BOOLEAN -> {
        if (boolValue) {
          booleanCols[0][row >>> 6] |= 1L << (row & 63);
        }
      }
      case COLUMN_KIND_STRING_DICT -> stringDictIdCols[0][row] = clean
          ? appendBorrowedStringUtf8(0, stringUtf8Value, stringUtf8Length)
          : appendBorrowedStringUtf8(0, EMPTY_UTF8, 0);
      case COLUMN_KIND_STRING_SET -> {
        int appended = 0;
        if (clean && stringSetValues != null) {
          for (int i = 0; i < stringSetLength; i++) {
            final String value = stringSetValues[i];
            if (value != null) {
              appendSetElement(0, appendString(0, value));
              appended++;
            }
          }
        }
        stringSetCountCols[0][row] = appended;
      }
      default -> throw new IllegalStateException("Unknown column kind " + kind);
    }
    rowCount++;
    return true;
  }

  /**
   * Validate the complete extractor row before {@link #ensureCapacity} or any page/dictionary
   * mutation.
   */
  private void validateExtractedUtf8Row(final long[] longValues, final boolean[] boolValues,
      final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    if (longValues == null || longValues.length < columnCount) {
      throw new IllegalArgumentException("longValues must contain at least " + columnCount + " columns");
    }
    if (boolValues == null || boolValues.length < columnCount) {
      throw new IllegalArgumentException("boolValues must contain at least " + columnCount + " columns");
    }
    if (stringUtf8Values.length < columnCount) {
      throw new IllegalArgumentException("stringUtf8Values must contain at least " + columnCount + " columns");
    }
    if (stringUtf8Lengths != null && stringUtf8Lengths.length < columnCount) {
      throw new IllegalArgumentException("stringUtf8Lengths must contain at least " + columnCount + " columns");
    }
    if (stringSetValues != null && stringSetValues.length < columnCount) {
      throw new IllegalArgumentException("stringSetValues must contain at least " + columnCount + " columns");
    }
    if (present != null && present.length < columnCount) {
      throw new IllegalArgumentException("present must contain at least " + columnCount + " columns");
    }
    if (unrepresentable != null && unrepresentable.length < columnCount) {
      throw new IllegalArgumentException("unrepresentable must contain at least " + columnCount + " columns");
    }
    if (nonIntegral != null && nonIntegral.length < columnCount) {
      throw new IllegalArgumentException("nonIntegral must contain at least " + columnCount + " columns");
    }
    if (nonDoubleSource != null && nonDoubleSource.length < columnCount) {
      throw new IllegalArgumentException("nonDoubleSource must contain at least " + columnCount + " columns");
    }
    for (int c = 0; c < columnCount; c++) {
      if (columnKinds[c] != COLUMN_KIND_STRING_DICT && columnKinds[c] != COLUMN_KIND_STRING_GLOBAL) {
        continue;
      }
      final boolean clean = (present == null || present[c]) && (unrepresentable == null || !unrepresentable[c]);
      if (!clean) {
        continue;
      }
      extractedUtf8Length(c, stringUtf8Values[c], stringUtf8Lengths);
      if (columnKinds[c] == COLUMN_KIND_STRING_GLOBAL
          && (globalDicts == null || globalDicts.length <= c || globalDicts[c] == null)) {
        throw new IllegalStateException("column " + c + " is STRING_GLOBAL but no value dictionary was attached");
      }
    }
  }

  private boolean appendRowInternal(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String @Nullable [] stringValues, final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource, final boolean orderException) {
    return appendRowInternal(recordKey, longValues, boolValues, stringValues, stringUtf8Values, stringUtf8Lengths,
        stringSetValues, present, unrepresentable, nonIntegral, nonDoubleSource, orderException, false);
  }

  /**
   * {@code globalIdsResolved}: a STRING_GLOBAL cell's value dictionary id is taken from
   * {@code longValues[c]} instead of being interned — the open-row-group tail replay
   * ({@link ProjectionOpenRowGroupTail}) re-appends rows whose ids the writer already resolved, on
   * readers that have no dictionary writer.
   */
  private boolean appendRowInternal(final long recordKey, final long[] longValues, final boolean[] boolValues,
      final String @Nullable [] stringValues, final byte[][] stringUtf8Values, final int @Nullable [] stringUtf8Lengths,
      final String @Nullable [][] stringSetValues, final boolean[] present, final boolean[] unrepresentable,
      final boolean[] nonIntegral, final boolean[] nonDoubleSource, final boolean orderException,
      final boolean globalIdsResolved) {
    if (rowCount == MAX_ROWS)
      return false;
    if (stringUtf8Values == null) {
      validateLegacyRow(longValues, boolValues, stringValues, stringSetValues, present, unrepresentable, nonIntegral,
          nonDoubleSource);
    }
    ensureCapacity();
    final int row = rowCount;
    recordKeys[row] = recordKey;
    appendSyntheticOrderLabel(row);
    if (orderException) {
      if (orderExceptionBits == null) {
        orderExceptionBits = new long[(MAX_ROWS + 63) >>> 6];
      }
      hasOrderExceptions = true;
      orderExceptionBits[row >>> 6] |= 1L << (row & 63);
    } else {
      if (recordKey < firstRecordKey)
        firstRecordKey = recordKey;
      if (recordKey > lastRecordKey)
        lastRecordKey = recordKey;
    }
    for (int c = 0; c < columnCount; c++) {
      final boolean isPresent = present == null || present[c];
      final boolean isUnrepresentable = unrepresentable != null && unrepresentable[c];
      if (isPresent) {
        presenceCols[c][row >>> 6] |= 1L << (row & 63);
      }
      if (isUnrepresentable) {
        columnUnrepresentable[c] = true;
      }
      if (nonIntegral != null && nonIntegral[c]) {
        columnNonIntegral[c] = true;
      }
      final boolean clean = isPresent && !isUnrepresentable;
      if (isPresent && (columnKinds[c] == COLUMN_KIND_NUMERIC_DOUBLE || columnKinds[c] == COLUMN_KIND_TIMESTAMP)
          && (nonDoubleSource == null || nonDoubleSource[c])) {
        columnSawImpureSource[c] = true;
      }
      switch (columnKinds[c]) {
        case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE -> {
          final long v = longValues[c];
          numericCols[c][row] = v;
          if (clean) {
            if (v < columnMin[c])
              columnMin[c] = v;
            if (v > columnMax[c])
              columnMax[c] = v;
          }
        }
        // Absent and unrepresentable cells store id 0, which is never minted — so "no value" needs
        // no placeholder entry in the dictionary the way a per-leaf dict column's "" does, and the
        // zone map stays a range over real ids because only clean cells widen it.
        case COLUMN_KIND_STRING_GLOBAL -> {
          final long id = clean
              ? globalIdsResolved
                  ? longValues[c]
                  : stringUtf8Values == null
                      ? internGlobal(c, Objects.requireNonNull(stringValues)[c])
                      : internGlobalUtf8(c, stringUtf8Values[c],
                          extractedUtf8Length(c, stringUtf8Values[c], stringUtf8Lengths))
              : 0L;
          numericCols[c][row] = id;
          if (clean) {
            if (id < columnMin[c])
              columnMin[c] = id;
            if (id > columnMax[c])
              columnMax[c] = id;
          }
        }
        case COLUMN_KIND_BOOLEAN -> {
          if (boolValues[c]) {
            booleanCols[c][row >>> 6] |= 1L << (row & 63);
          }
        }
        // Absent / unrepresentable cells intern the "" DEFAULT regardless of
        // what the caller left in the scratch slot — this makes "every
        // non-empty dictionary entry was interned by a clean present row" a
        // STRUCTURAL invariant of the leaf (the dictionary-union
        // count-distinct kernel depends on it), not a builder convention.
        case COLUMN_KIND_STRING_DICT -> stringDictIdCols[c][row] = stringUtf8Values == null
            ? appendString(c, clean
                ? Objects.requireNonNull(stringValues)[c]
                : "")
            : clean
                ? appendBorrowedStringUtf8(c, stringUtf8Values[c],
                    extractedUtf8Length(c, stringUtf8Values[c], stringUtf8Lengths))
                : appendBorrowedStringUtf8(c, EMPTY_UTF8, 0);
        case COLUMN_KIND_STRING_SET -> {
          // An absent or unrepresentable set contributes NO elements, which is exactly right for
          // an existential: a record without the field, or with an empty array, satisfies nothing.
          // It needs no "" placeholder the way a scalar dict column does, because a zero count
          // already says the row has nothing to match.
          final String[] elems = stringSetValues == null
              ? null
              : stringSetValues[c];
          int n = 0;
          if (clean && elems != null) {
            for (final String e : elems) {
              if (e == null) {
                continue;
              }
              appendSetElement(c, appendString(c, e));
              n++;
            }
          }
          stringSetCountCols[c][row] = n;
        }
        default -> throw new IllegalStateException("Unknown column kind " + columnKinds[c]);
      }
    }
    rowCount++;
    return true;
  }

  /**
   * Validate the legacy String entry point completely before the page or a global dictionary mutates.
   */
  private void validateLegacyRow(final long[] longValues, final boolean[] boolValues,
      final String @Nullable [] stringValues, final String @Nullable [][] stringSetValues, final boolean[] present,
      final boolean[] unrepresentable, final boolean[] nonIntegral, final boolean[] nonDoubleSource) {
    if (longValues == null || longValues.length < columnCount) {
      throw new IllegalArgumentException("longValues must contain at least " + columnCount + " columns");
    }
    if (boolValues == null || boolValues.length < columnCount) {
      throw new IllegalArgumentException("boolValues must contain at least " + columnCount + " columns");
    }
    if (stringValues == null || stringValues.length < columnCount) {
      throw new IllegalArgumentException("stringValues must contain at least " + columnCount + " columns");
    }
    if (stringSetValues != null && stringSetValues.length < columnCount) {
      throw new IllegalArgumentException("stringSetValues must contain at least " + columnCount + " columns");
    }
    if (present != null && present.length < columnCount) {
      throw new IllegalArgumentException("present must contain at least " + columnCount + " columns");
    }
    if (unrepresentable != null && unrepresentable.length < columnCount) {
      throw new IllegalArgumentException("unrepresentable must contain at least " + columnCount + " columns");
    }
    if (nonIntegral != null && nonIntegral.length < columnCount) {
      throw new IllegalArgumentException("nonIntegral must contain at least " + columnCount + " columns");
    }
    if (nonDoubleSource != null && nonDoubleSource.length < columnCount) {
      throw new IllegalArgumentException("nonDoubleSource must contain at least " + columnCount + " columns");
    }
    for (int c = 0; c < columnCount; c++) {
      final boolean clean = (present == null || present[c]) && (unrepresentable == null || !unrepresentable[c]);
      if (!clean) {
        continue;
      }
      if (columnKinds[c] == COLUMN_KIND_STRING_DICT && stringValues[c] == null) {
        throw new IllegalArgumentException("stringValues[" + c + "] must not be null for a clean STRING_DICT cell");
      }
      if (columnKinds[c] == COLUMN_KIND_STRING_GLOBAL
          && (globalDicts == null || globalDicts.length <= c || globalDicts[c] == null)) {
        throw new IllegalStateException("column " + c + " is STRING_GLOBAL but no value dictionary was attached");
      }
    }
  }

  /**
   * Intern {@code value} into column {@code c}'s per-leaf dictionary and return its dict-id.
   * Dictionary is append-only within one leaf; grown amortised. Dict-id fits in the
   * {@code dictIdBitWidth} computed at serialize time.
   */
  /** Append one dict id to column {@code c}'s flat element run, growing amortised. */
  private void appendSetElement(final int c, final int dictId) {
    int[] ids = stringSetIdCols[c];
    final int len = stringSetLen[c];
    if (len == ids.length) {
      final int[] grown = new int[len << 1];
      System.arraycopy(ids, 0, grown, 0, len);
      stringSetIdCols[c] = grown;
      ids = grown;
    }
    ids[len] = dictId;
    stringSetLen[c] = len + 1;
  }

  /**
   * Attach the resource-wide value dictionaries a {@link #COLUMN_KIND_STRING_GLOBAL} column interns
   * into. One array shared by every leaf of a build; slots for other kinds stay {@code null}.
   *
   * @param dictionaries per-column writers, index-aligned with the column kinds
   */
  void setGlobalDictionaries(final GlobalValueDictionaryEncoder @Nullable [] dictionaries) {
    this.globalDicts = dictionaries;
  }

  /** Intern one value into column {@code c}'s resource-wide dictionary and return its id. */
  private long internGlobal(final int c, final String value) {
    final GlobalValueDictionaryEncoder dictionary = globalDicts == null
        ? null
        : globalDicts[c];
    if (dictionary == null) {
      throw new IllegalStateException("column " + c + " is STRING_GLOBAL but no value dictionary was attached");
    }
    return dictionary.intern(value == null
        ? ""
        : value);
  }

  /** Intern semantic UTF-8 bytes without manufacturing an intermediate {@link String}. */
  private long internGlobalUtf8(final int c, final byte[] bytes, final int length) {
    final GlobalValueDictionaryEncoder dictionary = globalDicts == null
        ? null
        : globalDicts[c];
    if (dictionary == null) {
      throw new IllegalStateException("column " + c + " is STRING_GLOBAL but no value dictionary was attached");
    }
    return dictionary.intern(bytes, 0, length);
  }

  /**
   * Re-encode a {@link #COLUMN_KIND_STRING_DICT} column as {@link #COLUMN_KIND_STRING_GLOBAL},
   * interning this leaf's dictionary entries into the resource-wide one.
   *
   * <p>
   * Exists because the cardinality that decides between the two kinds is only knowable after some
   * rows have been seen. The builder buffers the leading leaves, measures, and then converts the ones
   * it already built rather than walking the resource twice — the per-leaf dictionary it is
   * converting from is exactly the set of distinct values it would otherwise have to re-derive.
   *
   * <p>
   * Interning is per DICTIONARY ENTRY, not per row: a leaf's rows are then remapped by an array
   * lookup.
   *
   * <p>
   * Flips the column's KIND on this page. Each page holds its OWN copy of the kinds array (the
   * constructor clones what it is handed), so this affects nothing else — the builder separately
   * flips the extractor's array so that later leaves are built as global from the start.
   *
   * @param c the column to convert
   *        <p>
   *        Takes the ENCODER interface rather than the concrete writer, because the same conversion
   *        serves two callers with opposite dictionary lifetimes: the builder's promotion, which
   *        mints ids into a dictionary it is still filling, and a build against a dictionary that is
   *        already complete, where {@code intern} resolves and refuses an unknown value instead of
   *        appending one. The body only ever calls {@code intern}, so the distinction belongs to the
   *        encoder and not here.
   *        </p>
   *
   * @param dictionary the resource-wide dictionary to resolve against
   */
  void convertStringDictColumnToGlobal(final int c, final GlobalValueDictionaryEncoder dictionary) {
    convertStringDictColumn(c, dictionary, COLUMN_KIND_STRING_GLOBAL, -1);
  }

  /**
   * Re-encode a {@link #COLUMN_KIND_STRING_DICT} column as {@link #COLUMN_KIND_STRING_SEGMENT},
   * interning into the dictionary of the segment this row group lies in.
   *
   * <p>
   * Identical to {@link #convertStringDictColumnToGlobal} but for the kind it lands on, because the
   * work IS identical: intern each of this leaf's distinct entries once and replace the id lane. What
   * differs is what the resulting ids mean, and that is the kind byte's job to say — see
   * {@link #COLUMN_KIND_STRING_SEGMENT}.
   * </p>
   *
   * @param c the column to convert
   * @param dictionary this leaf's segment's dictionary for this column
   */
  void convertStringDictColumnToSegment(final int c, final GlobalValueDictionaryEncoder dictionary, final int segment) {
    if (segment < 0) {
      throw new IllegalArgumentException("segment must not be negative: " + segment);
    }
    convertStringDictColumn(c, dictionary, COLUMN_KIND_STRING_SEGMENT, segment);
  }

  /**
   * A segment-scoped cell: the segment in the high 32 bits, the dictionary id in the low 32.
   *
   * <p>
   * The id alone does not identify a value — the same id names different values in different segments
   * — so a resolver handed one cell and nothing else could not answer. Carrying the segment IN the
   * cell means every site that resolves, compares or materialises a cell needs no extra argument
   * threaded to it, which is the difference between one adapter and a hundred call sites.
   * </p>
   *
   * <p>
   * It costs nothing on disk. A row group never straddles a segment boundary, so every cell in a leaf
   * carries the SAME high bits, and the lane is FOR-packed against the leaf's own minimum — the
   * deltas, and therefore the packed width, are exactly what they were for a bare id.
   * </p>
   */
  public static long packSegmentCell(final int segment, final int id) {
    return ((long) segment << 32) | (id & 0xFFFFFFFFL);
  }

  /** The segment of a {@link #packSegmentCell packed} cell. */
  public static int segmentOfCell(final long cell) {
    return (int) (cell >>> 32);
  }

  /** The dictionary id of a {@link #packSegmentCell packed} cell. */
  public static int idOfCell(final long cell) {
    return (int) cell;
  }

  private void convertStringDictColumn(final int c, final GlobalValueDictionaryEncoder dictionary,
      final byte targetKind, final int segment) {
    checkColumn(c);
    if (columnKinds[c] != COLUMN_KIND_STRING_DICT) {
      throw new IllegalStateException("column " + c + " is kind " + columnKinds[c] + ", not STRING_DICT");
    }
    if (dictionary == null) {
      throw new NullPointerException("dictionary must not be null");
    }
    final long[] converted = new long[MAX_ROWS];
    if (rowCount > 0) {
      final int[] ids = stringDictIdCols[c];
      // Memo per dict entry; 0 doubles as "not yet interned" because minted ids start at 1.
      final long[] localToGlobal = new long[stringDictionarySize(c)];
      final long[] presence = presenceCols[c];
      long min = Long.MAX_VALUE;
      long max = Long.MIN_VALUE;
      for (int row = 0; row < rowCount; row++) {
        // Absent cells carry the "" a dict column interns as a placeholder; they map to id 0
        // ("no id"), matching what the streaming append path stores, rather than to a real entry
        // for the empty string. Present-but-unrepresentable cells are not distinguishable here
        // (the flag is per column, not per row) and do not need to be: a column carrying one is
        // declined wholesale by every consumer.
        if ((presence[row >>> 6] & (1L << (row & 63))) == 0) {
          converted[row] = 0L;
          continue;
        }
        final int local = ids[row];
        long global = localToGlobal[local];
        if (global == 0L) {
          final byte[] bytes = stringDictionaryEntryBacking(c, local);
          final int interned =
              dictionary.intern(bytes, stringDictionaryEntryOffset(c, local), stringDictionaryEntryLength(c, local));
          global = segment < 0
              ? interned
              : packSegmentCell(segment, interned);
          localToGlobal[local] = global;
        }
        converted[row] = global;
        if (global < min) {
          min = global;
        }
        if (global > max) {
          max = global;
        }
      }
      columnMin[c] = min;
      columnMax[c] = max;
    }
    installGlobalIdLane(c, converted, targetKind);
  }

  /**
   * Re-encode a {@link #COLUMN_KIND_STRING_DICT} column as {@link #COLUMN_KIND_STRING_GLOBAL} using
   * ids this leaf's entries were ALREADY assigned, rather than interning them now.
   *
   * <p>
   * This is the rank pass's half of {@link #convertStringDictColumnToGlobal}. The two differ in
   * exactly one thing and it is the whole point of the pass: interning assigns ids in first-seen
   * order, which no amount of bookkeeping makes a rank, whereas a rank is a property of the whole
   * value set and can only be known after every leaf has been read. So the pass computes the mapping
   * globally and hands it back here per leaf.
   * </p>
   *
   * <p>
   * The mapping is by LOCAL DICTIONARY ENTRY, not by row, and it is required to be TOTAL over the
   * entries this leaf actually references: a missing entry is a defect in the pass that produced it,
   * and silently writing id 0 would turn a present value into an absent cell — a wrong answer that no
   * later stage could detect. It is therefore refused by name.
   * </p>
   *
   * @param c the column to convert
   * @param localToGlobal global id per local dictionary entry, indexed by local id
   */
  void remapStringDictColumnToGlobal(final int c, final int[] localToGlobal) {
    checkColumn(c);
    if (columnKinds[c] != COLUMN_KIND_STRING_DICT) {
      throw new IllegalStateException("column " + c + " is kind " + columnKinds[c] + ", not STRING_DICT");
    }
    if (localToGlobal == null) {
      throw new NullPointerException("localToGlobal must not be null");
    }
    final long[] converted = new long[MAX_ROWS];
    if (rowCount > 0) {
      final int entries = stringDictionarySize(c);
      if (localToGlobal.length < entries) {
        throw new IllegalStateException(
            "rank mapping covers " + localToGlobal.length + " entries, leaf column " + c + " has " + entries);
      }
      final int[] ids = stringDictIdCols[c];
      final long[] presence = presenceCols[c];
      long min = Long.MAX_VALUE;
      long max = Long.MIN_VALUE;
      for (int row = 0; row < rowCount; row++) {
        if ((presence[row >>> 6] & (1L << (row & 63))) == 0) {
          converted[row] = 0L;
          continue;
        }
        final int local = ids[row];
        final int global = localToGlobal[local];
        if (global <= 0) {
          throw new IllegalStateException(
              "rank mapping has no id for local entry " + local + " of column " + c + ", referenced by row " + row);
        }
        converted[row] = global;
        if (global < min) {
          min = global;
        }
        if (global > max) {
          max = global;
        }
      }
      columnMin[c] = min;
      columnMax[c] = max;
    }
    installGlobalIdLane(c, converted);
  }

  /**
   * Install the id lane and drop every per-leaf dictionary structure the column no longer owns.
   *
   * <p>
   * Shared by both conversions so the teardown cannot drift between them — a stale
   * {@code stringDictHashes} left behind on one path would be read by a consumer that dispatches on
   * the NEW kind and finds the OLD side tables still populated.
   * </p>
   */
  private void installGlobalIdLane(final int c, final long[] converted) {
    installGlobalIdLane(c, converted, COLUMN_KIND_STRING_GLOBAL);
  }

  private void installGlobalIdLane(final int c, final long[] converted, final byte targetKind) {
    numericCols[c] = converted;
    stringDictIdCols[c] = null;
    stringDicts[c] = null;
    stringDictSlabs[c] = null;
    stringDictOffsets[c] = null;
    stringDictLengths[c] = null;
    stringDictSizes[c] = 0;
    stringDictSlabLengths[c] = 0;
    stringDictHashes[c] = null;
    stringDictHashSlots[c] = null;
    stringDictHashActive[c] = false;
    columnKinds[c] = targetKind;
  }

  private int appendString(final int c, final String value) {
    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    return appendStringUtf8(c, bytes, bytes.length, false);
  }

  /**
   * Intern a caller-owned semantic UTF-8 slice into a local dictionary. A newly-distinct value is
   * copied exactly once; a duplicate is compared in place and retained nowhere.
   */
  private int appendBorrowedStringUtf8(final int c, final byte[] bytes, final int length) {
    return appendStringUtf8(c, bytes, length, true);
  }

  /** Legacy String lane owns its freshly encoded array, while the extractor lane borrows scratch. */
  private int appendStringUtf8(final int c, final byte[] bytes, final int length, final boolean borrowed) {
    if (stringDictSlabs[c] != null) {
      return appendStringUtf8ToSlab(c, bytes, length);
    }
    return appendStringUtf8Legacy(c, bytes, length, borrowed);
  }

  /** Append to a newly-built scalar dictionary without retaining one array per distinct value. */
  private int appendStringUtf8ToSlab(final int c, final byte[] bytes, final int length) {
    final int size = stringDictSizes[c];
    final byte[] slab = stringDictSlabs[c];
    final int[] offsets = stringDictOffsets[c];
    final int[] lengths = stringDictLengths[c];
    int hash = 0;
    if (!stringDictHashActive[c]) {
      // Linear probe for genuinely small dictionaries is cheaper than hashing every input byte.
      // Comparing the borrowed extractor slice directly against the slab retains no caller-owned
      // storage.
      for (int i = 0; i < size; i++) {
        if (bytesEqual(slab, offsets[i], lengths[i], bytes, length)) {
          return i;
        }
      }
      if (size + 1 >= STRING_DICTIONARY_HASH_THRESHOLD) {
        initializeStringDictionaryHashIndex(c);
        hash = hashUtf8(bytes, 0, length);
      }
    } else {
      hash = hashUtf8(bytes, 0, length);
      final int existing = findStringDictionaryEntry(c, bytes, length, hash);
      if (existing >= 0) {
        return existing;
      }
    }

    final int used = stringDictSlabLengths[c];
    if (length > Integer.MAX_VALUE - used) {
      throw new IllegalStateException("STRING_DICT slab exceeds the maximum Java array size");
    }
    ensureStringDictionaryEntryCapacity(c, size + 1);
    ensureStringDictionarySlabCapacity(c, used + length);
    if (stringDictHashActive[c]) {
      ensureStringDictionaryHashCapacity(c, size + 1);
    }
    final byte[] destination = stringDictSlabs[c];
    if (length > 0) {
      System.arraycopy(bytes, 0, destination, used, length);
    }
    stringDictOffsets[c][size] = used;
    stringDictLengths[c][size] = length;
    stringDictSlabLengths[c] = used + length;
    stringDictSizes[c] = size + 1;
    if (stringDictHashActive[c]) {
      stringDictHashes[c][size] = hash;
      insertStringDictionaryHashSlot(stringDictHashSlots[c], hash, size);
    }
    // Any compatibility snapshot belongs to the preceding dictionary generation. It is detached,
    // so dropping this reference cannot mutate a caller that retained it.
    stringDicts[c] = null;
    updateStringDictionaryZoneMap(c, size);
    return size;
  }

  private void ensureStringDictionaryEntryCapacity(final int c, final int required) {
    final int[] currentOffsets = stringDictOffsets[c];
    if (currentOffsets.length >= required) {
      return;
    }
    final int capacity = Math.max(required, currentOffsets.length << 1);
    final int[] grownOffsets = new int[capacity];
    final int[] grownLengths = new int[capacity];
    System.arraycopy(currentOffsets, 0, grownOffsets, 0, stringDictSizes[c]);
    System.arraycopy(stringDictLengths[c], 0, grownLengths, 0, stringDictSizes[c]);
    stringDictOffsets[c] = grownOffsets;
    stringDictLengths[c] = grownLengths;
    final int[] currentHashes = stringDictHashes[c];
    if (currentHashes != null) {
      final int[] grownHashes = new int[capacity];
      System.arraycopy(currentHashes, 0, grownHashes, 0, stringDictSizes[c]);
      stringDictHashes[c] = grownHashes;
    }
  }

  private void initializeStringDictionaryHashIndex(final int c) {
    int[] hashes = stringDictHashes[c];
    if (hashes == null) {
      hashes = new int[stringDictOffsets[c].length];
    }
    int[] slots = stringDictHashSlots[c];
    if (slots == null) {
      slots = new int[INITIAL_STRING_DICTIONARY_HASH_CAPACITY];
    } else {
      Arrays.fill(slots, 0);
    }
    final byte[] slab = stringDictSlabs[c];
    final int size = stringDictSizes[c];
    for (int dictId = 0; dictId < size; dictId++) {
      final int hash = hashUtf8(slab, stringDictOffsets[c][dictId], stringDictLengths[c][dictId]);
      hashes[dictId] = hash;
      insertStringDictionaryHashSlot(slots, hash, dictId);
    }
    stringDictHashes[c] = hashes;
    stringDictHashSlots[c] = slots;
    stringDictHashActive[c] = true;
  }

  private int findStringDictionaryEntry(final int c, final byte[] bytes, final int length, final int hash) {
    final int[] slots = stringDictHashSlots[c];
    final int mask = slots.length - 1;
    int slot = mixUtf8Hash(hash) & mask;
    int encodedId;
    while ((encodedId = slots[slot]) != 0) {
      final int dictId = encodedId - 1;
      if (stringDictHashes[c][dictId] == hash && stringDictLengths[c][dictId] == length
          && bytesEqual(stringDictSlabs[c], stringDictOffsets[c][dictId], length, bytes, length)) {
        return dictId;
      }
      slot = (slot + 1) & mask;
    }
    return -1;
  }

  private void ensureStringDictionaryHashCapacity(final int c, final int requiredEntries) {
    final int[] current = stringDictHashSlots[c];
    if (requiredEntries <= (current.length >>> 1)) {
      return;
    }
    int capacity = current.length << 1;
    while (requiredEntries > (capacity >>> 1)) {
      capacity <<= 1;
    }
    final int[] replacement = new int[capacity];
    final int size = stringDictSizes[c];
    for (int dictId = 0; dictId < size; dictId++) {
      insertStringDictionaryHashSlot(replacement, stringDictHashes[c][dictId], dictId);
    }
    stringDictHashSlots[c] = replacement;
  }

  private static void insertStringDictionaryHashSlot(final int[] slots, final int hash, final int dictId) {
    final int mask = slots.length - 1;
    int slot = mixUtf8Hash(hash) & mask;
    while (slots[slot] != 0) {
      slot = (slot + 1) & mask;
    }
    slots[slot] = dictId + 1;
  }

  private static int hashUtf8(final byte[] bytes, final int offset, final int length) {
    int hash = 1;
    for (int i = offset, end = offset + length; i < end; i++) {
      hash = 31 * hash + bytes[i];
    }
    return hash;
  }

  private static int mixUtf8Hash(final int hash) {
    final int mixed = hash * 0x9E3779B9;
    return mixed ^ mixed >>> 16;
  }

  private void ensureStringDictionarySlabCapacity(final int c, final int required) {
    final byte[] current = stringDictSlabs[c];
    if (current.length >= required) {
      return;
    }
    int capacity = current.length;
    while (capacity < required) {
      final int grown = capacity << 1;
      if (grown <= capacity) {
        capacity = required;
        break;
      }
      capacity = grown;
    }
    final byte[] replacement = new byte[capacity];
    System.arraycopy(current, 0, replacement, 0, stringDictSlabLengths[c]);
    stringDictSlabs[c] = replacement;
  }

  /** Historical pointer-array append used by STRING_SET and deserialised scalar dictionaries. */
  private int appendStringUtf8Legacy(final int c, final byte[] bytes, final int length, final boolean borrowed) {
    final byte[][] dict = stringDicts[c];
    // Linear probe for small dictionaries is cheaper than HashMap bookkeeping;
    // at the typical analytical-column cardinality (8-50) this is 1-2 cache lines.
    int size = 0;
    for (int i = 0; i < dict.length; i++) {
      if (dict[i] == null) {
        size = i;
        break;
      }
      size = i + 1;
      if (bytesEqual(dict[i], bytes, length))
        return i;
    }
    if (size == dict.length) {
      final byte[][] grown = new byte[dict.length << 1][];
      System.arraycopy(dict, 0, grown, 0, dict.length);
      stringDicts[c] = grown;
    }
    if (length == 0) {
      stringDicts[c][size] = EMPTY_UTF8;
    } else if (borrowed) {
      final byte[] owned = new byte[length];
      System.arraycopy(bytes, 0, owned, 0, length);
      stringDicts[c][size] = owned;
    } else {
      stringDicts[c][size] = bytes;
    }
    updateStringDictionaryZoneMap(c, size);
    return size;
  }

  private void updateStringDictionaryZoneMap(final int c, final int dictId) {
    if (dictId < columnMin[c])
      columnMin[c] = dictId;
    if (dictId > columnMax[c])
      columnMax[c] = dictId;
  }

  private static int extractedUtf8Length(final int column, final byte[] value, final int @Nullable [] lengths) {
    if (value == null) {
      throw new IllegalStateException("extractor supplied null UTF-8 bytes for clean scalar string column " + column);
    }
    final int length = lengths == null
        ? value.length
        : lengths[column];
    if (length < 0 || length > value.length) {
      throw new IllegalArgumentException("extractor supplied UTF-8 length " + length + " for column " + column
          + " backed by a " + value.length + "-byte array");
    }
    return length;
  }

  private static boolean bytesEqual(final byte[] a, final byte[] b, final int bLength) {
    return bytesEqual(a, 0, a.length, b, bLength);
  }

  private static boolean bytesEqual(final byte[] a, final int aOffset, final int aLength, final byte[] b,
      final int bLength) {
    return aLength == bLength && Arrays.equals(a, aOffset, aOffset + aLength, b, 0, bLength);
  }

  /**
   * Parse a serialised leaf byte[] back into a live {@link ProjectionIndexRowGroupPage}. Inverse of
   * {@link #serialize}. The presence tail is mandatory — a payload whose trailing bytes don't form a
   * valid tail (length, footer length field, and magic must all agree) is rejected as corrupt rather
   * than misread.
   *
   * @throws IllegalStateException when the payload carries no valid presence tail
   */
  public static ProjectionIndexRowGroupPage deserialize(final byte[] payload) {
    final ByteBuffer bb = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
    final int rowCount = bb.getInt();
    final int columnCount = bb.getInt();
    final long firstRecordKey = bb.getLong();
    final long lastRecordKey = bb.getLong();
    final byte[] kinds = new byte[columnCount];
    bb.get(kinds);
    final ProjectionIndexRowGroupPage page = new ProjectionIndexRowGroupPage(kinds);
    page.rowCount = rowCount;
    page.firstRecordKey = firstRecordKey;
    page.lastRecordKey = lastRecordKey;
    if (rowCount > 0) {
      page.ensureCapacity(false);
      for (int i = 0; i < rowCount; i++)
        page.recordKeys[i] = bb.getLong();
    }
    final byte orderKind = bb.get();
    if (orderKind == ORDER_EXCEPTIONS_DENSE) {
      final int orderWords = (rowCount + 63) >>> 6;
      if (orderWords == 0) {
        throw new IllegalStateException("empty projection leaf cannot carry a dense order bitmap");
      }
      page.orderExceptionBits = new long[orderWords];
      page.hasOrderExceptions = true;
      for (int i = 0; i < orderWords; i++)
        page.orderExceptionBits[i] = bb.getLong();
    } else if (orderKind != ORDER_EXCEPTIONS_NONE) {
      throw new IllegalStateException("unknown projection order-exception kind " + orderKind);
    }
    validateOrderMetadata(rowCount, firstRecordKey, lastRecordKey, page.recordKeys, page.orderExceptionBits);
    final int orderLabelLength = bb.getInt();
    if (orderLabelLength < 0 || orderLabelLength > MAX_ORDER_LABEL_BYTES) {
      throw new IllegalStateException("invalid projection Dewey order-label byte length " + orderLabelLength);
    }
    final int[] orderLabelOffsets = new int[MAX_ROWS + 1];
    for (int row = 0; row <= rowCount; row++) {
      orderLabelOffsets[row] = bb.getInt();
    }
    final byte[] orderLabelBytes = new byte[Math.max(4096, orderLabelLength)];
    bb.get(orderLabelBytes, 0, orderLabelLength);
    validateOrderLabels(rowCount, orderLabelBytes, orderLabelOffsets, orderLabelLength);
    page.orderLabelBytes = orderLabelBytes;
    page.orderLabelOffsets = orderLabelOffsets;
    page.orderLabelLength = orderLabelLength;
    if (rowCount > 0) {
      for (int c = 0; c < columnCount; c++) {
        page.columnMin[c] = bb.getLong();
        page.columnMax[c] = bb.getLong();
        switch (kinds[c]) {
          case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_STRING_GLOBAL,
              COLUMN_KIND_STRING_SEGMENT, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE -> {
            final long[] col = page.numericCols[c];
            for (int i = 0; i < rowCount; i++)
              col[i] = bb.getLong();
          }
          case COLUMN_KIND_BOOLEAN -> {
            final int wordCount = (rowCount + 63) >>> 6;
            final long[] bits = page.booleanCols[c];
            for (int i = 0; i < wordCount; i++)
              bits[i] = bb.getLong();
          }
          case COLUMN_KIND_STRING_DICT -> {
            final int dictSize = bb.getInt();
            final int[] lengths = new int[dictSize];
            for (int i = 0; i < dictSize; i++)
              lengths[i] = bb.getInt();
            final byte[][] dict = new byte[Math.max(16, dictSize)][];
            for (int i = 0; i < dictSize; i++) {
              dict[i] = new byte[lengths[i]];
              bb.get(dict[i]);
            }
            page.stringDicts[c] = dict;
            // Cold/raw compatibility keeps the historical byte[][] ownership shape. Disable the
            // empty builder slab ensureCapacity created for this constructor instance.
            page.stringDictSlabs[c] = null;
            page.stringDictOffsets[c] = null;
            page.stringDictLengths[c] = null;
            final int[] ids = page.stringDictIdCols[c];
            for (int i = 0; i < rowCount; i++)
              ids[i] = bb.getInt();
          }
          case COLUMN_KIND_STRING_SET -> {
            final int dictSize = bb.getInt();
            final int[] lengths = new int[dictSize];
            for (int i = 0; i < dictSize; i++)
              lengths[i] = bb.getInt();
            final byte[][] dict = new byte[Math.max(16, dictSize)][];
            for (int i = 0; i < dictSize; i++) {
              dict[i] = new byte[lengths[i]];
              bb.get(dict[i]);
            }
            page.stringDicts[c] = dict;
            final int[] counts = page.stringSetCountCols[c];
            int total = 0;
            for (int i = 0; i < rowCount; i++) {
              counts[i] = bb.getInt();
              total += counts[i];
            }
            final int[] elems = new int[Math.max(MAX_ROWS, total)];
            for (int i = 0; i < total; i++)
              elems[i] = bb.getInt();
            page.stringSetIdCols[c] = elems;
            page.stringSetLen[c] = total;
          }
          default -> throw new IllegalStateException("Unknown column kind " + kinds[c]);
        }
      }
    }
    // Presence tail. The column stream ends exactly at bb.position(); a valid
    // tail must account for every remaining byte (flags + presence words +
    // 8-byte footer with the magic). Anything else is corrupt — never misread.
    final int tailStart = bb.position();
    final int presWords = rowCount > 0
        ? (rowCount + 63) >>> 6
        : 0;
    final int expectedTailLen = columnCount + columnCount * presWords * 8;
    if (payload.length != tailStart + expectedTailLen + 9
        || getIntLE(payload, payload.length - 4) != PRESENCE_TAIL_MAGIC
        || payload[payload.length - 5] != PRESENCE_TAIL_VERSION
        || getIntLE(payload, payload.length - 9) != expectedTailLen) {
      throw new IllegalStateException("Corrupt projection leaf: no valid presence tail (payload " + payload.length
          + " bytes, column stream ends at " + tailStart + ", expected tail " + (expectedTailLen + 9) + " bytes)");
    }
    for (int c = 0; c < columnCount; c++) {
      page.columnUnrepresentable[c] = (payload[tailStart + c] & COLUMN_FLAG_UNREPRESENTABLE) != 0;
      page.columnNonIntegral[c] = (payload[tailStart + c] & COLUMN_FLAG_NON_INTEGRAL) != 0;
      page.columnSawImpureSource[c] =
          (page.columnKinds[c] == COLUMN_KIND_NUMERIC_DOUBLE || page.columnKinds[c] == COLUMN_KIND_TIMESTAMP)
              && (payload[tailStart + c] & COLUMN_FLAG_PURE_DOUBLE_SOURCE) == 0;
    }
    if (rowCount > 0) {
      for (int c = 0; c < columnCount; c++) {
        final long[] bits = page.presenceCols[c];
        final int base = tailStart + columnCount + c * presWords * 8;
        for (int w = 0; w < presWords; w++) {
          bits[w] = getLongLE(payload, base + w * 8);
        }
      }
    }
    return page;
  }

  private static int getIntLE(final byte[] b, final int off) {
    return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8) | ((b[off + 2] & 0xFF) << 16) | ((b[off + 3] & 0xFF) << 24);
  }

  private static long getLongLE(final byte[] b, final int off) {
    return (getIntLE(b, off) & 0xFFFFFFFFL) | ((long) getIntLE(b, off + 4) << 32);
  }

  /**
   * Serialise the current page state to a byte[] matching the on-disk shape documented in the class
   * javadoc. Zero-allocation on the hot scan path is preserved by the reader — ser is a cold path
   * used only during commit.
   */
  public byte[] serialize() {
    validateOrderMetadata(rowCount, firstRecordKey, lastRecordKey, recordKeys, hasOrderExceptions
        ? orderExceptionBits
        : null);
    final ByteArrayOutputStream baos = new ByteArrayOutputStream(4096);
    final ByteBuffer header = ByteBuffer.allocate(8 + 16 + columnCount).order(ByteOrder.LITTLE_ENDIAN);
    header.putInt(rowCount);
    header.putInt(columnCount);
    header.putLong(firstRecordKey);
    header.putLong(lastRecordKey);
    for (int c = 0; c < columnCount; c++)
      header.put(columnKinds[c]);
    baos.write(header.array(), 0, header.position());
    if (rowCount == 0) {
      baos.write(ORDER_EXCEPTIONS_NONE);
      writeOrderLabels(baos);
      writePresenceTail(baos);
      return baos.toByteArray();
    }
    // recordKeys
    final ByteBuffer recBuf = ByteBuffer.allocate(rowCount * 8).order(ByteOrder.LITTLE_ENDIAN);
    for (int i = 0; i < rowCount; i++)
      recBuf.putLong(recordKeys[i]);
    baos.write(recBuf.array(), 0, recBuf.position());
    if (!hasOrderExceptions) {
      baos.write(ORDER_EXCEPTIONS_NONE);
    } else {
      baos.write(ORDER_EXCEPTIONS_DENSE);
      final int orderWords = (rowCount + 63) >>> 6;
      final ByteBuffer orderBuf = ByteBuffer.allocate(orderWords * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      for (int i = 0; i < orderWords; i++)
        orderBuf.putLong(orderExceptionBits[i]);
      baos.write(orderBuf.array(), 0, orderBuf.position());
    }
    writeOrderLabels(baos);
    // per-column
    for (int c = 0; c < columnCount; c++) {
      final ByteBuffer colHdr = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
      colHdr.putLong(columnMin[c]);
      colHdr.putLong(columnMax[c]);
      baos.write(colHdr.array(), 0, colHdr.position());
      switch (columnKinds[c]) {
        case COLUMN_KIND_NUMERIC_LONG, COLUMN_KIND_NUMERIC_DOUBLE, COLUMN_KIND_STRING_GLOBAL,
            COLUMN_KIND_STRING_SEGMENT, COLUMN_KIND_TIMESTAMP, COLUMN_KIND_DATE ->
          writeLongs(baos, numericCols[c], rowCount);
        case COLUMN_KIND_BOOLEAN -> writeLongs(baos, booleanCols[c], (rowCount + 63) >>> 6);
        case COLUMN_KIND_STRING_DICT -> {
          writeDictionary(baos, c);
          // dict-ids — packed 32-bit per entry for now; bit-packing is a later codec refinement.
          writeInts(baos, stringDictIdCols[c], rowCount);
        }
        case COLUMN_KIND_STRING_SET -> {
          writeDictionary(baos, c);
          // Per-row counts, then the flat element run. The counts come first so a reader can size
          // the run before reading it, and their sum IS the run length — no separate total.
          writeInts(baos, stringSetCountCols[c], rowCount);
          writeInts(baos, stringSetIdCols[c], stringSetLen[c]);
        }
        default -> throw new IllegalStateException("Unknown column kind " + columnKinds[c]);
      }
    }
    writePresenceTail(baos);
    return baos.toByteArray();
  }

  private static void writeLongs(final ByteArrayOutputStream baos, final long[] values, final int count) {
    final ByteBuffer b = ByteBuffer.allocate(count * 8).order(ByteOrder.LITTLE_ENDIAN);
    for (int i = 0; i < count; i++) {
      b.putLong(values[i]);
    }
    baos.write(b.array(), 0, b.position());
  }

  private static void writeInts(final ByteArrayOutputStream baos, final int[] values, final int count) {
    final ByteBuffer b = ByteBuffer.allocate(count * 4).order(ByteOrder.LITTLE_ENDIAN);
    for (int i = 0; i < count; i++) {
      b.putInt(values[i]);
    }
    baos.write(b.array(), 0, b.position());
  }

  /** Entry count, then each entry's length, then the entries — the layout both string kinds share. */
  private void writeDictionary(final ByteArrayOutputStream baos, final int column) {
    final int dictSize = stringDictionarySize(column);
    final ByteBuffer dh = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(dictSize);
    baos.write(dh.array(), 0, dh.position());
    final ByteBuffer dl = ByteBuffer.allocate(dictSize * 4).order(ByteOrder.LITTLE_ENDIAN);
    for (int i = 0; i < dictSize; i++) {
      dl.putInt(stringDictionaryEntryLength(column, i));
    }
    baos.write(dl.array(), 0, dl.position());
    for (int i = 0; i < dictSize; i++) {
      baos.write(stringDictionaryEntryBacking(column, i), stringDictionaryEntryOffset(column, i),
          stringDictionaryEntryLength(column, i));
    }
  }

  /** Append the presence tail. */
  private void writePresenceTail(final ByteArrayOutputStream baos) {
    final int presWords = rowCount > 0
        ? (rowCount + 63) >>> 6
        : 0;
    final int tailLen = columnCount + columnCount * presWords * 8;
    final ByteBuffer tail = ByteBuffer.allocate(tailLen + 9).order(ByteOrder.LITTLE_ENDIAN);
    for (int c = 0; c < columnCount; c++) {
      tail.put(columnFlagsByte(c));
    }
    if (presWords > 0) {
      for (int c = 0; c < columnCount; c++) {
        final long[] bits = presenceCols[c];
        for (int w = 0; w < presWords; w++)
          tail.putLong(bits[w]);
      }
    }
    tail.putInt(tailLen);
    tail.put(PRESENCE_TAIL_VERSION);
    tail.putInt(PRESENCE_TAIL_MAGIC);
    baos.write(tail.array(), 0, tail.position());
  }

  /**
   * Per-column flags byte of the tail: bit0 = unrepresentable seen, bit1 = non-integral seen, bit2 =
   * pure double sources (NUMERIC_DOUBLE columns only — positive assertion).
   */
  private byte columnFlagsByte(final int c) {
    byte flags = columnUnrepresentable[c]
        ? COLUMN_FLAG_UNREPRESENTABLE
        : 0;
    if (columnNonIntegral[c]) {
      flags |= COLUMN_FLAG_NON_INTEGRAL;
    }
    if (columnPureDoubleSource(c) || columnPureUtcTimestamp(c)) {
      flags |= COLUMN_FLAG_PURE_DOUBLE_SOURCE;
    }
    return flags;
  }

}
