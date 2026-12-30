/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.node.DeweyIDEncoder;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.settings.Fixed;
import io.sirix.utils.ReplayWorkDiagnostics;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Objects;
import java.util.function.LongFunction;

/**
 * Projection-owned document ordering: the order labels this index sorts its rows by are minted and
 * stored by the index itself, never read off the document's nodes, so a projection index works on a
 * DEFAULT resource created with {@code storeDeweyIDs} off.
 *
 * <h2>Granularity</h2> The directory holds ONE slot per PROJECTED RECORD plus one per node on a
 * record's root path (the record set's container chain, which every record of a set shares). Fields
 * inside a record — the overwhelming majority of a document's nodes, roughly thirteen out of every
 * fourteen on the ClickBench corpus — never take a slot and never cost the ingestion hot path a
 * read or a write.
 *
 * <h2>Laziness</h2> Nothing is written when a node changes. A label is minted the first time
 * {@link Accessor#fullLabel} or {@link Accessor#fullLabelBytes} needs it. A record's first lookup
 * also labels its consecutive unlabelled siblings. Minting places the new label strictly between
 * the nearest LABELLED left and right siblings, which makes the result independent of the order
 * records are minted in: an unlabelled sibling is always filled in later, strictly inside its own
 * (correct) bounds.
 *
 * <h2>Bounded labels</h2> Siblings that arrive at one place, singly or in batches, take labels a
 * fixed step apart, so the usual patterns never lengthen a label. A place that is split again and
 * again does: once a minted label passes {@link #MAX_LOCAL_DIVISIONS} divisions the
 * {@link RelabelSink} is told, and {@link Accessor#relabelCluster} gives the siblings around it,
 * which were all placed there since the shared part of their labels came into use, short labels
 * again. Minting itself never changes another node's label (FMT-310).
 */
final class ProjectionStructuralOrderDirectory {
  static final long BASE = 1L << 50;
  static final long NODE_KEY_LIMIT = 1L << 48;
  static final long LIMIT = BASE + NODE_KEY_LIMIT;

  private static final long NULL_NODE_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final byte FORMAT_VERSION = 1;
  private static final int FORMAT_HEADER_BYTES = 1;
  private static final int MAX_LOCAL_LABEL_BYTES = 1 << 14;
  private static final int MAX_ANCESTORS = 1 << 15;
  private static final int MAX_FULL_LABEL_DIVISIONS = 1 << 16;

  /** Divisions a local label may keep; a longer one is relabelled with its cluster (FMT-310). */
  static final int MAX_LOCAL_DIVISIONS = 8;
  /**
   * Rows the narrowest cluster may hold; each wider one may hold 2^{@link #CLUSTER_GROWTH_BITS} times
   * more.
   */
  private static final long CLUSTER_ROWS = 32L;
  private static final int CLUSTER_GROWTH_BITS = 3;
  /** Distance of two siblings that are placed next to an open end. */
  private static final int OPEN_END_GAP = 256;
  /** Values of a division that the label encoding stores in at most four bytes. */
  private static final long FOUR_BYTE_VALUES = 1L << 28;
  /** Where a run starts in a division no sibling uses yet: with room on both sides. */
  private static final long FRESH_START = FOUR_BYTE_VALUES >> 1;
  /** Every value a division has, below {@code Integer.MAX_VALUE}. */
  private static final long DIVISION_VALUES = Integer.MAX_VALUE - 1L;
  /** Odd division a carried append sequence restarts at, keeping the label's odd division LAST. */
  private static final int APPEND_CARRY_DIVISION = 17;
  /** Division the very first label under a parent takes, leaving slack on BOTH sides. */
  private static final int FIRST_LOCAL_DIVISION = (1 << 13) + 1;

  private ProjectionStructuralOrderDirectory() {}

  /**
   * What happens to labels that grew too long. Every mint takes one — there is no way to pass "no
   * sink" and silently leave long labels behind; a caller that cannot rewrite persisted rows names
   * that fact by passing {@link #SEALED}.
   */
  interface RelabelSink {
    /**
     * For callers whose rows are not rewritable: a full build and a bulk load emit their rows in
     * document order into storage they have already sealed. Rows already emitted cannot follow a later
     * relabel; these callers retain their append labels without cluster shortening.
     */
    RelabelSink SEALED = new RelabelSink() {
      @Override
      public void crowded(final long nodeKey) {}

      @Override
      public long relabelled(final long nodeKey) {
        throw new IllegalStateException("a sealed projection order sink cannot re-label node " + nodeKey);
      }
    };

    /**
     * The node just got a label of more than {@link #MAX_LOCAL_DIVISIONS} divisions. The label is
     * valid; the caller passes the node to {@link Accessor#relabelCluster} once its pass is complete.
     */
    void crowded(long nodeKey);

    /**
     * The node gets another label, so the persisted labels of the rows at or below it must follow.
     *
     * @return the number of those rows, at least 1
     */
    long relabelled(long nodeKey);
  }

  /**
   * The three slot operations the accessor needs, so the SAME minting logic backs a persisted build
   * and a build that never touches storage.
   *
   * <p>
   * Order labels are only comparable within one label space: the change listener mints every
   * post-build record's label with {@link Accessor#fullLabel} and compares it against the labels the
   * build wrote, so a builder that invents its own sequence produces an index whose lane cannot be
   * extended. This seam is what makes the label space a property of the DOCUMENT rather than of the
   * entry point that happened to build it.
   * </p>
   */
  interface SlotStore {
    /** The slot's bytes, or {@code null} when it was never written or was tombstoned. */
    byte @Nullable [] get(long slotKey);

    /** Write {@code value}, which is never empty. */
    void put(long slotKey, byte[] value);

    /** Forget the slot; a no-op when it holds nothing. */
    void tombstone(long slotKey);
  }

  /** The persisted store: one HOT slot per labelled node, in this directory's reserved key range. */
  private record HotSlotStore(ProjectionIndexHOTStorage storage) implements SlotStore {
    private HotSlotStore {
      Objects.requireNonNull(storage, "storage must not be null");
    }

    @Override
    public byte @Nullable [] get(final long slotKey) {
      return storage.getStructuralOrderSlot(slotKey);
    }

    @Override
    public void put(final long slotKey, final byte[] value) {
      storage.putStructuralOrderSlot(slotKey, value);
    }

    @Override
    public void tombstone(final long slotKey) {
      storage.tombstoneStructuralOrderSlot(slotKey);
    }
  }

  /**
   * The heap store used by a build that emits row groups without persisting them. It holds one entry
   * per labelled node — records and their container chain — which is the same order of magnitude as
   * the leaves such a build already accumulates in memory.
   */
  private static final class HeapSlotStore implements SlotStore {
    private final Long2ObjectOpenHashMap<byte[]> slots = new Long2ObjectOpenHashMap<>();

    @Override
    public byte @Nullable [] get(final long slotKey) {
      return slots.get(slotKey);
    }

    @Override
    public void put(final long slotKey, final byte[] value) {
      slots.put(slotKey, value);
    }

    @Override
    public void tombstone(final long slotKey) {
      slots.remove(slotKey);
    }
  }

  static Accessor open(final ProjectionIndexHOTStorage storage) {
    return new Accessor(new HotSlotStore(storage));
  }

  /**
   * A directory backed by the heap, for a build that emits its row groups to a caller instead of to
   * storage. Same minting, same labels — only the slots live elsewhere.
   */
  static Accessor inMemory() {
    return new Accessor(new HeapSlotStore());
  }

  static boolean ownsSlot(final long slotKey) {
    return slotKey >= BASE && slotKey < LIMIT;
  }

  private static long slotKey(final long nodeKey) {
    validateNodeKey(nodeKey, "node");
    return BASE + nodeKey;
  }

  private static void validateNodeKey(final long nodeKey, final String role) {
    if (nodeKey < 0 || nodeKey >= NODE_KEY_LIMIT) {
      throw new IllegalArgumentException(
          role + " key is outside the projection structural-order namespace: " + nodeKey);
    }
  }

  private static void validateOptionalNodeKey(final long nodeKey, final String role) {
    if (nodeKey != NULL_NODE_KEY) {
      validateNodeKey(nodeKey, role);
    }
  }

  static final class Accessor {
    private final SlotStore store;

    // Writer-confined scratch. The encoder takes exact-length arrays. Keep separate lanes for
    // values that can be live together and never retain an unbounded set of exceptional lengths.
    private final DivisionBuffers current = new DivisionBuffers();
    private final DivisionBuffers lowerBound = new DivisionBuffers();
    private final DivisionBuffers upperBound = new DivisionBuffers();
    private final DivisionBuffers full = new DivisionBuffers();
    private final Spread spread = new Spread();
    private long[] ancestry = new long[16];
    private int[] divisions = new int[16];
    private int[] decoded = new int[32];
    private byte[] canonical = new byte[64];
    private final LongArrayList before = new LongArrayList();
    private final LongArrayList after = new LongArrayList();

    /**
     * Epoch-lived prefix cache for {@link #fullLabelForInOrderAppend}: the document root's and the
     * record-set container's local suffixes are shared by every record of an in-order load, so they are
     * read from the store once per accessor rather than once per record.
     */
    private long cachedInOrderContainerKey = NULL_NODE_KEY;
    private long cachedInOrderDocumentRootKey = NULL_NODE_KEY;
    private int @Nullable [] cachedInOrderDocumentRootSuffix;
    private int @Nullable [] cachedInOrderContainerSuffix;
    private @Nullable SirixDeweyID lastInOrderAppendedLocal;

    private Accessor(final SlotStore store) {
      this.store = Objects.requireNonNull(store, "store must not be null");
    }

    /** Establish the document root's label so every record's ancestry terminates in a known slot. */
    void seedRoot(final long nodeKey) {
      validateNodeKey(nodeKey, "document root");
      if (localLabel(nodeKey) == null) {
        putLocalLabel(nodeKey, firstLocalLabel());
      }
    }

    /**
     * The full label of {@code recordKey} appended IN DOCUMENT ORDER as the newest record of
     * {@code containerKey}'s record set, minted without a single document lookup.
     *
     * <p>
     * Byte-equivalent to {@link #fullLabel} for exactly this arrival, by the following argument. The
     * ancestry {@code fullLabel} would walk is [record, container, document root] — the caller names it
     * instead of reading it, which is what removes the node lookups. The record's local label is the
     * {@code append} step ({@link #firstLocalLabel()} for the first record, else
     * {@link #nextAppendLabel} of the PREVIOUS record's local): {@code mintRun} assigns exactly that
     * sequence whatever run batching a drain produced, because an append run's labels depend only on
     * the run's lower bound and every record's lower bound here is its predecessor. The container is
     * minted alone with open bounds, exactly as {@code ensureLocalLabel} mints a container whose
     * siblings carry no labels — the caller's contract is that the container has none (the parallel
     * importer's record set is the document root's only child).
     *
     * <p>
     * This lane refuses a label of more than {@link #MAX_LOCAL_DIVISIONS} divisions, which an
     * append-only sequence reaches only after several {@code nextAppendLabel} carries, beyond 10^9
     * records per container.
     *
     * @param previousRecordLocal the LOCAL label the previous record of this load received, or
     *        {@code null} for the load's first record; the caller carries it across accessor lifetimes
     *        (one accessor exists per storage epoch)
     * @return the record's full label; the freshly minted LOCAL label is available from
     *         {@link #lastInOrderAppendedLocal()} for the caller to carry forward
     */
    SirixDeweyID fullLabelForInOrderAppend(final long recordKey, final long containerKey, final long documentRootKey,
        final @Nullable SirixDeweyID previousRecordLocal) {
      validateNodeKey(recordKey, "node");
      validateNodeKey(containerKey, "container");
      validateNodeKey(documentRootKey, "document root");
      if (cachedInOrderDocumentRootKey != documentRootKey || cachedInOrderDocumentRootSuffix == null) {
        cachedInOrderDocumentRootSuffix = requireLocalLabel(documentRootKey, "document root").getDivisionValues();
        cachedInOrderDocumentRootKey = documentRootKey;
      }
      if (cachedInOrderContainerKey != containerKey || cachedInOrderContainerSuffix == null) {
        SirixDeweyID containerLocal = localLabel(containerKey);
        if (containerLocal == null) {
          // Mint alone with open bounds — identical to ensureLocalLabel's container mint when no
          // sibling carries a label, which is this lane's contract.
          containerLocal = firstLocalLabel();
          putLocalLabel(containerKey, containerLocal);
        }
        cachedInOrderContainerSuffix = containerLocal.getDivisionValues();
        cachedInOrderContainerKey = containerKey;
      }
      final SirixDeweyID recordLocal = previousRecordLocal == null
          ? firstLocalLabel()
          : nextAppendLabel(previousRecordLocal);
      if (isCrowded(recordLocal)) {
        throw new IllegalStateException("in-order projection append label for record " + recordKey + " crossed the "
            + "limit of " + MAX_LOCAL_DIVISIONS + " divisions — unreachable for an append-only "
            + "sequence below ~10^9 records per container, and the sealed drain lane would keep the label anyway");
      }
      putLocalLabel(recordKey, recordLocal);
      lastInOrderAppendedLocal = recordLocal;

      final int[] documentRootSuffix = cachedInOrderDocumentRootSuffix;
      final int[] containerSuffix = cachedInOrderContainerSuffix;
      final int[] recordDivisions = recordLocal.getDivisionValues();
      final int documentRootSuffixLength = documentRootSuffix.length - 1;
      final int containerSuffixLength = containerSuffix.length - 1;
      final int recordSuffixLength = recordDivisions.length - 1;
      final int divisionCount = 1 + documentRootSuffixLength + containerSuffixLength + recordSuffixLength;
      if (divisionCount > MAX_FULL_LABEL_DIVISIONS) {
        throw new IllegalStateException(
            "projection structural label exceeds " + MAX_FULL_LABEL_DIVISIONS + " divisions");
      }
      final int[] divisions = full.ofLength(divisionCount);
      divisions[0] = 1;
      int at = 1;
      System.arraycopy(documentRootSuffix, 1, divisions, at, documentRootSuffixLength);
      at += documentRootSuffixLength;
      System.arraycopy(containerSuffix, 1, divisions, at, containerSuffixLength);
      at += containerSuffixLength;
      System.arraycopy(recordDivisions, 1, divisions, at, recordSuffixLength);
      final SirixDeweyID fullLabel = new SirixDeweyID(divisionCount, divisions);
      if (fullLabel.toBytes().length > ProjectionIndexRowGroupPage.MAX_ORDER_LABEL_BYTES) {
        throw new IllegalStateException("projection structural label exceeds the bounded order-label lane");
      }
      return fullLabel;
    }

    /** The LOCAL label {@link #fullLabelForInOrderAppend} minted last — the caller's carry state. */
    @Nullable
    SirixDeweyID lastInOrderAppendedLocal() {
      return lastInOrderAppendedLocal;
    }

    void remove(final long nodeKey) {
      store.tombstone(slotKey(nodeKey));
    }

    /**
     * A node whose position changed (a subtree move) may now sit outside its own label's interval.
     * Re-mint it in that case, and ONLY in that case. An unlabelled node is left alone: it is not on a
     * record's root path yet, and {@link #fullLabel} mints it against its new neighbours when it
     * becomes one.
     */
    void relabelDisplaced(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup, final RelabelSink sink) {
      validateNodeKey(nodeKey, "node");
      Objects.requireNonNull(nodeLookup);
      Objects.requireNonNull(sink);
      final int[] existing = readLocal(nodeKey, current);
      if (existing == null) {
        return;
      }
      final long leftKey = labelledSibling(nodeKey, true, nodeLookup);
      final long rightKey = labelledSibling(nodeKey, false, nodeLookup);
      final int[] left = optionalLocalLabel(leftKey, lowerBound);
      final int[] right = optionalLocalLabel(rightKey, upperBound);
      if ((left == null || Arrays.compare(left, existing) < 0)
          && (right == null || Arrays.compare(existing, right) < 0)) {
        return;
      }
      mint(nodeKey, left, right, 0L, 1L, sink);
    }

    /**
     * The record's document-order label: its own local label prefixed by every ancestor's, minted on
     * demand.
     */
    SirixDeweyID fullLabel(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup, final RelabelSink sink) {
      final int count = assemble(nodeKey, nodeLookup, Objects.requireNonNull(sink));
      final SirixDeweyID label = new SirixDeweyID(count, divisions);
      checkLength(label.toBytes());
      return label;
    }

    /** Maintenance retains only bytes, so it need not materialise a Dewey ID per row. */
    byte[] fullLabelBytes(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup, final RelabelSink sink) {
      final int count = assemble(nodeKey, nodeLookup, Objects.requireNonNull(sink));
      final int[] row = full.ofLength(count);
      System.arraycopy(divisions, 0, row, 0, count);
      final byte[] bytes = DeweyIDEncoder.encode(row);
      checkLength(bytes);
      return bytes;
    }

    /** Write an already installed label, or return the negated space needed without touching dst. */
    int writeFullLabel(final long nodeKey, final LongFunction<ImmutableNode> lookup, final byte[] dst,
        final int offset) {
      final int count = assemble(nodeKey, lookup, null);
      final int[] row = full.ofLength(count);
      System.arraycopy(divisions, 0, row, 0, count);
      final int length = (DeweyIDEncoder.calculateTotalBits(row) + 7) >>> 3;
      if (length > dst.length - offset) {
        return -length;
      }
      Arrays.fill(dst, offset, offset + length, (byte) 0);
      return DeweyIDEncoder.encodeToBuffer(row, dst, offset);
    }

    private int assemble(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup,
        final @Nullable RelabelSink sink) {
      validateNodeKey(nodeKey, "node");
      Objects.requireNonNull(nodeLookup);

      int depth = 1;
      ancestry[0] = nodeKey;
      long tortoise = nodeKey;
      long hare = parentKey(nodeKey, nodeLookup);
      int power = 1;
      int cycleLength = 1;
      while (hare != NULL_NODE_KEY) {
        if (tortoise == hare) {
          throw new IllegalStateException("cycle in projection structural ancestry at node " + hare);
        }
        if (depth == MAX_ANCESTORS) {
          throw new IllegalStateException("projection structural ancestry exceeds " + MAX_ANCESTORS + " nodes");
        }
        if (depth == ancestry.length) {
          ancestry = Arrays.copyOf(ancestry, Math.min(MAX_ANCESTORS, Math.multiplyExact(depth, 2)));
        }
        ancestry[depth++] = hare;
        if (power == cycleLength) {
          tortoise = hare;
          power = Math.multiplyExact(power, 2);
          cycleLength = 0;
        }
        hare = parentKey(hare, nodeLookup);
        cycleLength++;
      }

      int divisionCount = 1;
      divisions[0] = 1;
      for (int ancestryIndex = depth - 1; ancestryIndex >= 0; ancestryIndex--) {
        final long ancestorKey = ancestry[ancestryIndex];
        // The shortening pass must never mint missing ancestors while staging a leaf.
        final int[] localDivisions = sink == null
            ? readLocal(ancestorKey, current)
            : ensureLocalLabel(ancestorKey, nodeLookup, sink, ancestryIndex != 0);
        if (localDivisions == null) {
          throw new IllegalStateException("missing projection structural label for " + ancestorKey);
        }
        final int suffixLength = localDivisions.length - 1;
        final int required = Math.addExact(divisionCount, suffixLength);
        if (required > MAX_FULL_LABEL_DIVISIONS) {
          throw new IllegalStateException(
              "projection structural label exceeds " + MAX_FULL_LABEL_DIVISIONS + " divisions");
        }
        if (required > divisions.length) {
          int capacity = divisions.length;
          while (capacity < required) {
            capacity = Math.min(MAX_FULL_LABEL_DIVISIONS, Math.multiplyExact(capacity, 2));
          }
          divisions = Arrays.copyOf(divisions, capacity);
        }
        System.arraycopy(localDivisions, 1, divisions, divisionCount, suffixLength);
        divisionCount = required;
      }

      return divisionCount;
    }

    private static void checkLength(final byte[] bytes) {
      if (bytes.length > ProjectionIndexRowGroupPage.MAX_ORDER_LABEL_BYTES) {
        throw new IllegalStateException("projection structural label exceeds the bounded order-label lane");
      }
    }

    /**
     * Label {@code nodeKey}. A record lookup labels its whole maximal run of consecutive unlabelled
     * siblings; a container is labelled alone, reserving room for its unlabelled siblings.
     *
     * <p>
     * Minting one node at a time by probing outwards for a labelled bound is quadratic: every member of
     * an N-long unlabelled run would walk the rest of the run to find its bound, so a build over an
     * existing array — where no record is labelled yet — costs N²/2 document reads. The bounding pair
     * is therefore resolved ONCE for the run and the whole run is assigned in a single pass: three
     * sibling steps per record. The supported run size is specified by FMT-310.
     */
    private int[] ensureLocalLabel(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup,
        final RelabelSink sink, final boolean container) {
      final int[] existing = readLocal(nodeKey, current);
      if (existing != null) {
        return existing;
      }
      if (container) {
        // A container is labelled ALONE. Run minting exists to amortise a run of projected records
        // over one bound resolution; the siblings beside a container may be ordinary document nodes
        // that no record's root path crosses, and those take no slot. The place it takes among them
        // still leaves room for the ones that become containers later in the same pass.
        long lower = siblingKey(nodeKey, true, nodeLookup);
        long before = 0L;
        while (lower != NULL_NODE_KEY && !hasSlot(lower)) {
          lower = siblingKey(lower, true, nodeLookup);
          before++;
        }
        long upper = siblingKey(nodeKey, false, nodeLookup);
        long after = 0L;
        while (upper != NULL_NODE_KEY && !hasSlot(upper)) {
          upper = siblingKey(upper, false, nodeLookup);
          after++;
        }
        return mint(nodeKey, optionalLocalLabel(lower, lowerBound), optionalLocalLabel(upper, upperBound), before,
            before + 1L + after, sink);
      }
      mintRun(nodeKey, nodeLookup, sink);
      return requireDivisions(nodeKey, current);
    }

    private void mintRun(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup, final RelabelSink sink) {
      final long headKey = runHead(nodeKey, nodeLookup);
      final long lowerKey = siblingKey(headKey, true, nodeLookup);
      final int[] lower = optionalLocalLabel(lowerKey, lowerBound);

      long tailKey = headKey;
      long upperKey = NULL_NODE_KEY;
      long count = 1L;
      for (;;) {
        final long next = siblingKey(tailKey, false, nodeLookup);
        if (next == NULL_NODE_KEY) {
          break;
        }
        if (hasSlot(next)) {
          upperKey = next;
          break;
        }
        tailKey = next;
        count = Math.incrementExact(count);
        guardSiblingChain(count);
      }
      final int[] upper = optionalLocalLabel(upperKey, upperBound);
      if (lower != null && upper != null && Arrays.compare(lower, upper) >= 0) {
        throw new IllegalStateException("structural sibling labels are not strictly ordered");
      }

      // A spread has one depth throughout. An append can carry partway through the run, so only
      // the tail is guaranteed to have the maximum depth, regardless of which node requested it.
      if (upper != null) {
        spread.between(lower, upper, count);
      }
      long cursor = headKey;
      int[] label = lower;
      for (long index = 0L;; index++) {
        label = upper == null
            ? append(label)
            : spread.at(index);
        writeLocal(cursor, label);
        if (index + 1L == count) {
          if (label.length > MAX_LOCAL_DIVISIONS) {
            sink.crowded(tailKey);
          }
          return;
        }
        cursor = requireSibling(cursor, false, nodeLookup);
      }
    }

    /** The leftmost node of the maximal run of consecutive UNLABELLED siblings containing this one. */
    private long runHead(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup) {
      long head = nodeKey;
      long steps = 0L;
      for (;;) {
        final long previous = siblingKey(head, true, nodeLookup);
        if (previous == NULL_NODE_KEY || hasSlot(previous)) {
          return head;
        }
        head = previous;
        guardSiblingChain(++steps);
      }
    }

    private long requireSibling(final long nodeKey, final boolean leftward,
        final LongFunction<ImmutableNode> nodeLookup) {
      final long sibling = siblingKey(nodeKey, leftward, nodeLookup);
      if (sibling == NULL_NODE_KEY) {
        throw new IllegalStateException("projection structural-order run lost its sibling after node " + nodeKey);
      }
      return sibling;
    }

    /**
     * Label one node as member {@code index} of {@code count} siblings that share the interval between
     * the two labels.
     */
    private int[] mint(final long nodeKey, final int @Nullable [] left, final int @Nullable [] right, final long index,
        final long count, final RelabelSink sink) {
      if (left != null && right != null && Arrays.compare(left, right) >= 0) {
        throw new IllegalStateException("structural sibling labels are not strictly ordered");
      }
      final int[] minted = right == null
          ? append(left)
          : spread.between(left, right, count).at(index);
      writeLocal(nodeKey, minted);
      if (minted.length > MAX_LOCAL_DIVISIONS) {
        sink.crowded(nodeKey);
      }
      return minted;
    }

    private int[] append(final int @Nullable [] previous) {
      if (previous != null) {
        return advance(previous);
      }
      final int[] first = current.ofLength(2);
      first[0] = 1;
      first[1] = FIRST_LOCAL_DIVISION;
      return first;
    }

    /**
     * Shorten the label of a crowded node together with its cluster: the siblings whose labels share
     * its first {@code shared} divisions, so that all of them were placed there since that prefix came
     * into use. The longest prefix whose cluster is small enough for its length is taken. A wider
     * cluster therefore pays only after proportionally more rows were placed, which bounds the
     * relabelled rows per placed row (FMT-310 clause 4).
     */
    void relabelCluster(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup, final RelabelSink sink) {
      final int[] crowded = readLocal(nodeKey, current);
      if (crowded == null || crowded.length <= MAX_LOCAL_DIVISIONS) {
        return;
      }
      before.clear();
      after.clear();
      long lower = labelledSibling(nodeKey, true, nodeLookup);
      long upper = labelledSibling(nodeKey, false, nodeLookup);
      int sharedWithLower = sharedDivisions(lower, crowded);
      int sharedWithUpper = sharedDivisions(upper, crowded);
      long rows = sink.relabelled(nodeKey);
      int shared = MAX_LOCAL_DIVISIONS - 1;
      for (;;) {
        if (rows > clusterBound(shared)) {
          shared--;
        } else if (sharedWithLower >= shared) {
          before.add(lower);
          rows += sink.relabelled(lower);
          lower = labelledSibling(lower, true, nodeLookup);
          sharedWithLower = sharedDivisions(lower, crowded);
        } else if (sharedWithUpper >= shared) {
          after.add(upper);
          rows += sink.relabelled(upper);
          upper = labelledSibling(upper, false, nodeLookup);
          sharedWithUpper = sharedDivisions(upper, crowded);
        } else {
          break;
        }
      }

      // This place is split again and again, so its siblings get as much room as the division has.
      spread.fresh(crowded, shared, before.size() + 1L + after.size(), Integer.MAX_VALUE);
      long item = 0L;
      for (int index = before.size() - 1; index >= 0; index--) {
        writeLocal(before.getLong(index), spread.at(item++));
      }
      writeLocal(nodeKey, spread.at(item++));
      for (int index = 0; index < after.size(); index++) {
        writeLocal(after.getLong(index), spread.at(item++));
      }
    }

    /** Rows a cluster of siblings that share so many divisions may hold. */
    private static long clusterBound(final int shared) {
      return shared == 2
          ? Long.MAX_VALUE
          : CLUSTER_ROWS << CLUSTER_GROWTH_BITS * (MAX_LOCAL_DIVISIONS - 1 - shared);
    }

    /** How many divisions a sibling's label has in common with these; none without a sibling. */
    private int sharedDivisions(final long siblingKey, final int[] divisions) {
      return siblingKey == NULL_NODE_KEY
          ? 0
          : Arrays.mismatch(requireDivisions(siblingKey, lowerBound), divisions);
    }

    /** Whether a local label is too long to stay as it is (FMT-310 clause 3). */
    private static boolean isCrowded(final SirixDeweyID label) {
      return label.getDivisionValues().length > MAX_LOCAL_DIVISIONS;
    }

    private int @Nullable [] optionalLocalLabel(final long nodeKey, final DivisionBuffers buffer) {
      return nodeKey == NULL_NODE_KEY
          ? null
          : requireDivisions(nodeKey, buffer);
    }

    /**
     * The nearest sibling in one direction that already owns a slot, skipping unlabelled ones.
     *
     * <p>
     * Callers that mint reach this only for the single-node case; a run is bounded once by
     * {@link #mintRun} instead. There is deliberately no step cap here: refusing to label a valid
     * document because one of its arrays is long would abort an otherwise valid transaction. The only
     * bound is the node-key space itself, which a sibling chain cannot exceed without a cycle.
     */
    private long labelledSibling(final long nodeKey, final boolean leftward,
        final LongFunction<ImmutableNode> nodeLookup) {
      long cursor = nodeKey;
      long steps = 0L;
      for (;;) {
        final long sibling = siblingKey(cursor, leftward, nodeLookup);
        if (sibling == NULL_NODE_KEY) {
          return NULL_NODE_KEY;
        }
        if (hasSlot(sibling)) {
          return sibling;
        }
        cursor = sibling;
        guardSiblingChain(++steps);
      }
    }

    private long siblingKey(final long nodeKey, final boolean leftward, final LongFunction<ImmutableNode> nodeLookup) {
      final ImmutableNode node = nodeLookup.apply(nodeKey);
      if (!(node instanceof final StructNode structural)) {
        return NULL_NODE_KEY;
      }
      final long sibling = leftward
          ? structural.getLeftSiblingKey()
          : structural.getRightSiblingKey();
      validateOptionalNodeKey(sibling, "sibling");
      if (sibling == nodeKey) {
        throw new IllegalStateException("cycle in projection structural sibling chain at node " + sibling);
      }
      return sibling;
    }

    private static void guardSiblingChain(final long steps) {
      if (steps >= NODE_KEY_LIMIT) {
        throw new IllegalStateException("cycle in projection structural sibling chain");
      }
    }

    private static long parentKey(final long nodeKey, final LongFunction<ImmutableNode> nodeLookup) {
      if (nodeKey == NULL_NODE_KEY) {
        return NULL_NODE_KEY;
      }
      validateNodeKey(nodeKey, "ancestor");
      final ImmutableNode node = nodeLookup.apply(nodeKey);
      if (node == null) {
        throw new IllegalStateException("missing structural node " + nodeKey + " while resolving projection order");
      }
      if (node.getNodeKey() != nodeKey) {
        throw new IllegalStateException(
            "structural node lookup returned " + node.getNodeKey() + " for requested node " + nodeKey);
      }
      final long parentKey = node.getParentKey();
      validateOptionalNodeKey(parentKey, "parent");
      if (parentKey == nodeKey) {
        throw new IllegalStateException("structural node " + nodeKey + " is its own parent");
      }
      return parentKey;
    }

    private SirixDeweyID requireLocalLabel(final long nodeKey, final String role) {
      final SirixDeweyID localLabel = localLabel(nodeKey);
      if (localLabel == null) {
        throw new IllegalStateException("missing projection structural-order label for " + role + " node " + nodeKey);
      }
      return localLabel;
    }

    @Nullable
    SirixDeweyID localLabel(final long nodeKey) {
      final int[] local = readLocal(nodeKey, current);
      return local == null
          ? null
          : new SirixDeweyID(local);
    }

    // Only probe membership while walking. The consumer validates the bound once, in readLocal.
    private boolean hasSlot(final long nodeKey) {
      return readSlot(nodeKey) != null;
    }

    private byte @Nullable [] readSlot(final long nodeKey) {
      ReplayWorkDiagnostics.projectionOrderSlotRead();
      return store.get(slotKey(nodeKey));
    }

    private int[] requireDivisions(final long nodeKey, final DivisionBuffers buffer) {
      final int[] local = readLocal(nodeKey, buffer);
      if (local == null) {
        throw new IllegalStateException("missing projection structural-order label for node " + nodeKey);
      }
      return local;
    }

    private int @Nullable [] readLocal(final long nodeKey, final DivisionBuffers buffer) {
      final byte[] encoded = readSlot(nodeKey);
      if (encoded == null) {
        return null;
      }
      final int length = encoded.length - FORMAT_HEADER_BYTES;
      if (encoded.length == 0 || encoded[0] != FORMAT_VERSION || length > MAX_LOCAL_LABEL_BYTES) {
        throw new IllegalStateException("invalid projection structural-order encoding for node " + nodeKey);
      }
      if (decoded.length < encoded.length) {
        decoded = new int[encoded.length];
      }
      final int count = SirixDeweyID.decodeDivisions(encoded, FORMAT_HEADER_BYTES, length, decoded);
      final int[] local = buffer.ofLength(count);
      System.arraycopy(decoded, 0, local, 0, count);
      // The unaligned encoder ORs bits into the destination, including a partial final byte.
      if (canonical.length < length) {
        canonical = new byte[length];
      } else {
        Arrays.fill(canonical, 0, length, (byte) 0);
      }
      if (count < 2 || containsInvalidLocalDivision(local)
          || DeweyIDEncoder.encodeToBuffer(local, canonical, 0) != length
          || !Arrays.equals(canonical, 0, length, encoded, FORMAT_HEADER_BYTES, encoded.length)) {
        throw new IllegalStateException("invalid projection structural-order label for node " + nodeKey);
      }
      return local;
    }

    private void putLocalLabel(final long nodeKey, final SirixDeweyID localLabel) {
      final int[] local = localLabel.getDivisionValues();
      if (local.length < 2 || local[0] != 1 || localLabel.getLevel() != 1 || containsInvalidLocalDivision(local)) {
        throw new IllegalStateException("invalid projection structural-order local label");
      }
      writeLocal(nodeKey, local);
    }

    private void writeLocal(final long nodeKey, final int[] local) {
      final int length = (DeweyIDEncoder.calculateTotalBits(local) + 7) >>> 3;
      if (length > MAX_LOCAL_LABEL_BYTES) {
        throw new IllegalStateException("projection structural-order label exceeds its bounded local encoding");
      }
      final byte[] encoded = new byte[FORMAT_HEADER_BYTES + length];
      encoded[0] = FORMAT_VERSION;
      DeweyIDEncoder.encodeToBuffer(local, encoded, FORMAT_HEADER_BYTES);
      store.put(slotKey(nodeKey), encoded);
    }

    /**
     * One step of an open-ended append sequence.
     *
     * <p>
     * {@link SirixDeweyID#newBetween(SirixDeweyID, SirixDeweyID)}'s open-ended branch advances the
     * final division by an unchecked {@code int} addition, so a long enough append run under one parent
     * wraps it negative — from {@link #FIRST_LOCAL_DIVISION} stepping by the sibling distance that is
     * reachable in the hundreds of millions of records. The wrap then surfaces from {@code toBytes()}
     * as an encoder complaint about a negative division, which names neither ordering nor the append
     * that caused it.
     *
     * <p>
     * The carry is applied HERE rather than inside {@code newBetween} because that method's contract is
     * to return a SIBLING at the same level: it forces the operand's level onto the result, and for the
     * document's own Dewey IDs an extra division is a descendant, not a sibling. Carrying there would
     * relocate nodes in the document's Dewey space. A projection order label is only ever compared,
     * never read as a tree position, so it may carry.
     *
     * <p>
     * The carry REPLACES the exhausted odd division with the next even one and appends a fresh odd
     * division. That is strictly greater (the replaced division alone decides the comparison) and it
     * preserves the shape the rest of this class depends on: exactly one odd division after the leading
     * 1, and it is the LAST. Keeping only the odd COUNT is not enough — {@code Spread} descends through
     * interior divisions when a gap is exhausted, which requires them even, and {@link #fullLabel}
     * concatenates suffixes that are prefix-free only under odd-last. The fresh odd division also
     * restores the full range for the next append run.
     */
    static SirixDeweyID nextAppendLabel(final SirixDeweyID previous) {
      // Advance the result's private copy before publishing it. The even step preserves its level.
      final SirixDeweyID next = new SirixDeweyID(previous.getDivisionValues());
      final int[] divisions = next.getDivisionValues();
      final int[] advanced = advance(divisions);
      return advanced == divisions
          ? next
          : new SirixDeweyID(advanced);
    }

    /** Mutates only a private copy or a run's borrowed lower bound. */
    private static int[] advance(final int[] divisions) {
      final int lastDivision = divisions[divisions.length - 1];
      final long candidate = (long) lastDivision + SirixDeweyID.getDistanceToSibling();
      if (candidate < Integer.MAX_VALUE) {
        divisions[divisions.length - 1] = (int) candidate;
        return divisions;
      }
      if (divisions.length + 1 > MAX_FULL_LABEL_DIVISIONS) {
        throw new IllegalStateException("projection structural-order append sequence exhausted its division budget");
      }
      final int separator = lastDivision + ((lastDivision & 1) == 0
          ? 2
          : 1);
      if (separator <= lastDivision) {
        throw new IllegalStateException("projection structural-order append sequence exhausted its division range");
      }
      final int[] carried = Arrays.copyOf(divisions, divisions.length + 1);
      carried[divisions.length - 1] = separator;
      carried[divisions.length] = APPEND_CARRY_DIVISION;
      return carried;
    }

    private static SirixDeweyID firstLocalLabel() {
      return SirixDeweyID.newRootID().getNewChildID(FIRST_LOCAL_DIVISION);
    }

    private static boolean containsInvalidLocalDivision(final int[] divisions) {
      for (int index = 1; index < divisions.length; index++) {
        if (divisions[index] < 2 || ((divisions[index] & 1) != 0) != (index == divisions.length - 1)) {
          return true;
        }
      }
      return false;
    }
  }

  private static final class DivisionBuffers {
    private final int[][] buffers = new int[17][];
    private int @Nullable [] large;

    int[] ofLength(final int count) {
      if (count >= buffers.length) {
        if (large == null || large.length != count) {
          large = new int[count];
        }
        return large;
      }
      int[] buffer = buffers[count];
      if (buffer == null) {
        buffer = new int[count];
        buffers[count] = buffer;
      }
      return buffer;
    }
  }

  /**
   * {@code count} strictly increasing level-1 labels strictly between {@code left} and {@code right}
   * (the lower bound may be absent).
   *
   * <p>
   * Between two labels of the same division the run is spread evenly. Next to only one label it takes
   * a fixed step from that label and leaves the rest of the division to the runs that follow, so runs
   * placed one after the other at the same end do not divide what is left between them.
   *
   * <p>
   * The interval arithmetic is resolved ONCE, in {@link #between}, and each label is generated on
   * demand by {@link #at}. A run of consecutive unlabelled siblings may be arbitrarily long, so
   * materialising one array per member would be a humongous allocation; a {@code Spread} is O(1) in
   * the run's length.
   *
   * <p>
   * The spread stays at the shortest division count that fits: only when the interval at the current
   * division is too tight does it descend one division — through an EVEN separator, which keeps the
   * "exactly one odd division after the leading 1" shape that makes concatenated ancestor suffixes
   * prefix-free. Every descent either follows a division of a given label or opens a fresh division,
   * so there are at most as many as the labels have divisions, and one more.
   */
  private static final class Spread {
    private final DivisionBuffers buffers = new DivisionBuffers();
    private int[] divisions = new int[0];
    private long low;
    private long span;
    private long count;

    private Spread set(final int[] prefix, final int shared, final long low, final long span, final long count) {
      if (span < 2L * (count + 1L)) {
        throw new IllegalStateException("a projection structural-order run of " + count + " siblings is too long");
      }
      divisions = buffers.ofLength(shared + 1);
      System.arraycopy(prefix, 0, divisions, 0, shared);
      this.low = low;
      this.span = span;
      this.count = count;
      return this;
    }

    /**
     * A run in a division under {@code prefix} that no sibling uses yet, its members at most
     * {@code widestGap} apart.
     */
    void fresh(final int[] prefix, final int shared, final long count, final int widestGap) {
      final long room = Math.max(FOUR_BYTE_VALUES, Math.min(DIVISION_VALUES, 2L * (count + 1L)));
      final long span = Math.min(room, widestGap * (count + 1L));
      set(prefix, shared, Math.min(FRESH_START, room - span), span, count);
    }

    /** A run between two labels in order, of which one may be {@code null} for an open end. */
    Spread between(final int @Nullable [] left, final int[] right, final long count) {
      if (count <= 0L) {
        throw new IllegalArgumentException("a structural-order spread needs at least one label");
      }
      int[] prefix = right;
      int[] lower = left;
      int[] upper = right;
      int index = 1;
      for (;;) {
        while (lower != null && upper != null && lower[index] == upper[index]) {
          index++;
        }
        final long low = lower == null
            ? 1L
            : lower[index];
        final long high = upper == null
            ? Integer.MAX_VALUE
            : upper[index];
        // Next to an open end a run takes no more than it needs, so the next one finds as much room.
        final long span = lower == null || upper == null
            ? Math.min(high - low, OPEN_END_GAP * (count + 1L))
            : high - low;
        if (span >= 2L * (count + 1L)) {
          return set(prefix, index, lower == null
              ? high - span
              : low, span, count);
        }

        final long separator = (low + 2L) & ~1L;
        if (separator < high) {
          fresh(prefix, index + 1, count, OPEN_END_GAP);
          divisions[index] = (int) separator;
          return this;
        }
        // The two values are neighbours: one of them is even, and its label goes on below it.
        if ((low & 1L) == 0L) {
          prefix = lower;
          upper = null;
        } else {
          prefix = upper;
          lower = null;
        }
        index++;
      }
    }

    int[] at(final long item) {
      if (item < 0L || item >= count) {
        throw new IndexOutOfBoundsException("structural-order spread item " + item + " of " + count);
      }
      // Borrowed until the next call. The slot encoder copies it before advancing.
      divisions[divisions.length - 1] = (int) (low + (item + 1L) * span / (count + 1L)) | 1;
      return divisions;
    }
  }
}
