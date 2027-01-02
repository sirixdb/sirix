package io.sirix.index.name;

import java.util.Objects;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.node.HashCountEntryNode;
import io.sirix.node.HashEntryNode;
import io.sirix.node.NodeKind;
import io.sirix.settings.Constants;
import io.sirix.utils.Utf8;
import it.unimi.dsi.fastutil.ints.Int2LongMap;
import it.unimi.dsi.fastutil.ints.Int2LongMaps;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectMaps;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectRBTreeMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;
import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.jspecify.annotations.Nullable;

/**
 * Names index structure.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
public final class Names {

  /**
   * Immutable dual representation: comparisons stay allocation-free while raw-name reads remain O(1).
   */
  private record NameEntry(String string, byte[] bytes) {
  }

  /**
   * The key a name node carries when it has no name. Never handed out by {@link #probe}.
   */
  private static final int NO_NAME_KEY = -1;

  /**
   * Map the hash of a name to the node key.
   */
  private final Int2LongMap countNodeMap;

  /**
   * Map the hash of a name to its name.
   */
  private final Int2ObjectMap<NameEntry> nameMap;

  /**
   * Map which is used to count the occurences of a name mapping.
   */
  private final Int2LongMap countNameMapping;

  private long maxNodeKey;

  private final int indexNumber;

  /**
   * Constructor creating a new index structure.
   *
   * @param indexNumber the index number / offset of the names instance
   */
  private Names(final int indexNumber) {
    this.indexNumber = indexNumber;
    countNodeMap = new Int2LongOpenHashMap();
    nameMap = new Int2ObjectOpenHashMap<>();
    countNameMapping = new Int2LongOpenHashMap();
  }

  /**
   * Copy constructor.
   *
   * @param names the names to copy from
   */
  private Names(final Names names) {
    this.indexNumber = names.indexNumber;
    this.maxNodeKey = names.maxNodeKey;
    this.countNodeMap = new Int2LongOpenHashMap(names.countNodeMap);
    this.nameMap = new Int2ObjectOpenHashMap<>(names.nameMap);
    this.countNameMapping = new Int2LongOpenHashMap(names.countNameMapping);
  }

  /**
   * Constructor to build index from a persistent storage.
   *
   * @param storageEngineReader the storage engine reader
   * @param indexNumber the kind of name dictionary
   * @param maxNodeKey the maximum node key
   */
  private Names(final StorageEngineReader storageEngineReader, final int indexNumber, final long maxNodeKey) {
    this.indexNumber = indexNumber;
    this.maxNodeKey = maxNodeKey;
    // Size by the number of LIVE names (grown on demand), never by maxNodeKey. Under name churn
    // maxNodeKey climbs without bound — every remove-then-re-add of a name does maxNodeKey++ in
    // setName — so pre-sizing to maxNodeKey/0.75 made each dictionary O(historical slot count)
    // (tens of MB) even though only a handful of names are live; with the bounded names cache
    // retaining hundreds of these, the Java heap OOMs. fastutil maps rehash cheaply up to the live
    // count, which is what actually bounds the populated entries below.
    countNodeMap = new Int2LongOpenHashMap();
    nameMap = new Int2ObjectOpenHashMap<>();
    countNameMapping = new Int2LongOpenHashMap();

    // TODO: Next refactoring iteration: Move this to a factory, just assign stuff in constructors
    for (long i = 1; i < maxNodeKey; i += 2) {
      final var nameNode = storageEngineReader.getRecord(i, IndexType.NAME, indexNumber);

      if (nameNode != null && nameNode.getKind() != NodeKind.DELETE) {
        final HashEntryNode hashEntryNode = (HashEntryNode) nameNode;

        final int key = hashEntryNode.getKey();

        final String name = hashEntryNode.getValue();
        nameMap.put(key, new NameEntry(name, getBytes(name)));

        final long nodeKeyOfCountNode = i + 1;
        final var countNode = storageEngineReader.getRecord(nodeKeyOfCountNode, IndexType.NAME, indexNumber);
        if (countNode == null) {
          throw new IllegalStateException("Node couldn't be fetched from persistent storage: " + nodeKeyOfCountNode);
        }

        final HashCountEntryNode hashKeyToNameCountEntryNode = (HashCountEntryNode) countNode;
        countNameMapping.put(key, hashKeyToNameCountEntryNode.getValue());
        countNodeMap.put(key, nodeKeyOfCountNode);
      }
    }
  }

  /**
   * Reconstruct from storage by iterating ONLY the live entry node-keys (O(live)), avoiding the
   * O(maxNodeKey) scan over the historical/tombstoned slot range that grows without bound under name
   * churn. {@code liveEntryNodeKeys} is the set of live {@link HashEntryNode} node-keys persisted in
   * the {@link io.sirix.page.NamePage}; each is read together with its paired count node at
   * {@code +1}. Produces an identical dictionary to the scan constructor (asserted by the
   * differential test).
   *
   * @param storageEngineReader the reader
   * @param indexNumber the dictionary offset
   * @param maxNodeKey the high-water mark (retained for subsequent allocations in {@link #setName})
   * @param liveEntryNodeKeys the live entry node-keys (not null)
   */
  private Names(final StorageEngineReader storageEngineReader, final int indexNumber, final long maxNodeKey,
      final Roaring64Bitmap liveEntryNodeKeys) {
    this.indexNumber = indexNumber;
    this.maxNodeKey = maxNodeKey;
    countNodeMap = new Int2LongOpenHashMap();
    nameMap = new Int2ObjectOpenHashMap<>();
    countNameMapping = new Int2LongOpenHashMap();

    final LongIterator it = liveEntryNodeKeys.getLongIterator();
    while (it.hasNext()) {
      final long entryNodeKey = it.next();
      final var nameNode = storageEngineReader.getRecord(entryNodeKey, IndexType.NAME, indexNumber);
      // Defensive: a live-set bit must resolve to a live HashEntryNode; skipping a stale bit keeps
      // reconstruction correct (the differential test asserts the bitmap equals the scan's live set).
      if (nameNode == null || nameNode.getKind() == NodeKind.DELETE) {
        continue;
      }
      final HashEntryNode hashEntryNode = (HashEntryNode) nameNode;
      final int key = hashEntryNode.getKey();
      final String name = hashEntryNode.getValue();
      nameMap.put(key, new NameEntry(name, getBytes(name)));

      final long nodeKeyOfCountNode = entryNodeKey + 1;
      final var countNode = storageEngineReader.getRecord(nodeKeyOfCountNode, IndexType.NAME, indexNumber);
      if (countNode == null) {
        throw new IllegalStateException("Node couldn't be fetched from persistent storage: " + nodeKeyOfCountNode);
      }
      final HashCountEntryNode hashKeyToNameCountEntryNode = (HashCountEntryNode) countNode;
      countNameMapping.put(key, hashKeyToNameCountEntryNode.getValue());
      countNodeMap.put(key, nodeKeyOfCountNode);
    }
  }

  /**
   * The live {@link HashEntryNode} node-keys of this dictionary — one per live name, computed as
   * {@code countNodeKey - 1}. O(live). The {@link io.sirix.page.NamePage} persists this so a later
   * revision reconstructs in O(live) rather than scanning {@code 1..maxNodeKey}.
   *
   * @return a fresh bitmap of the live entry node-keys
   */
  public Roaring64Bitmap liveEntryNodeKeys() {
    final Roaring64Bitmap bitmap = new Roaring64Bitmap();
    final var values = countNodeMap.values().iterator();
    while (values.hasNext()) {
      bitmap.add(values.nextLong() - 1L);
    }
    return bitmap;
  }

  /**
   * Content equality of the live dictionary — the {@code (key -> name)}, {@code (key -> count)} and
   * {@code (key -> countNodeKey)} mappings. Used by the reconstruction differential test to assert
   * the bitmap-driven reconstruction produces an identical dictionary to the {@code 1..maxNodeKey}
   * scan. ({@code byte[]} names are compared by value, not identity.)
   *
   * @param other the dictionary to compare against
   * @return true iff both hold identical live mappings
   */
  public boolean contentEquals(final Names other) {
    if (!countNameMapping.equals(other.countNameMapping) || !countNodeMap.equals(other.countNodeMap)
        || nameMap.size() != other.nameMap.size()) {
      return false;
    }
    for (final var entry : nameMap.int2ObjectEntrySet()) {
      final NameEntry otherEntry = other.nameMap.get(entry.getIntKey());
      if (otherEntry == null || !java.util.Arrays.equals(entry.getValue().bytes(), otherEntry.bytes())) {
        return false;
      }
    }
    return true;
  }

  public Names setMaxNodeKey(final long maxNodeKey) {
    this.maxNodeKey = maxNodeKey;
    return this;
  }

  /**
   * Remove one occurrence of a name. The entry of the last one goes with it, unless the next key of
   * the probe chain is in use: then it stays with a count of 0 (FMT-503), because a name that was
   * placed behind it is only found by a walk over it.
   *
   * @param key the key to remove
   */
  public void removeName(final int key, final StorageEngineWriter storageEngineWriter) {
    final long prevValue = countNameMapping.get(key);
    if (prevValue != 0) {
      final long countNodeKey = countNodeMap.get(key);

      if (prevValue - 1 == 0) {
        countNameMapping.put(key, 0);
        releaseUnusedEntries(key, storageEngineWriter);
        if (!nameMap.containsKey(key)) {
          return;
        }
      } else {
        countNameMapping.put(key, prevValue - 1);
      }
      final HashCountEntryNode hashCountEntryNode =
          storageEngineWriter.prepareRecordForModification(countNodeKey, IndexType.NAME, indexNumber);
      hashCountEntryNode.decrementValue();
    }
  }

  /**
   * Remove the entry at {@code lastKey} and the ones in front of it, as long as each has a count of 0
   * and no entry behind it (FMT-503).
   */
  private void releaseUnusedEntries(final int lastKey, final StorageEngineWriter storageEngineWriter) {
    int key = lastKey;
    while (nameMap.containsKey(key) && countNameMapping.get(key) == 0 && !nameMap.containsKey(nextKey(key))) {
      removeEntry(key, storageEngineWriter);

      if (key == 0) {
        // Two keys lead to 0: the largest one, and the one in front of the "no name" key.
        releaseUnusedEntries(Integer.MAX_VALUE, storageEngineWriter);
        key = NO_NAME_KEY - 1;
      } else if (key == Integer.MIN_VALUE) {
        return;
      } else {
        key--;
      }
    }
  }

  /**
   * The first key of the probe chain of a hash. -1 is the "this node has no name" sentinel every name
   * node carries, so it can never be handed out as a real key: a name stored there would read back as
   * having no name at all. It is skipped both here (a name CAN hash to -1) and mid-walk.
   */
  private static int firstKey(final int hash) {
    return hash == NO_NAME_KEY
        ? 0
        : hash;
  }

  /** The key behind this one in every probe chain. */
  private static int nextKey(final int key) {
    return key == Integer.MAX_VALUE || key == NO_NAME_KEY - 1
        ? 0
        : key + 1;
  }

  /**
   * Get bytes representation of a string value in a map.
   *
   * @param name the string representation
   * @return byte representation of a string value in a map
   */
  private static byte[] getBytes(final String name) {
    return name.getBytes(Constants.DEFAULT_ENCODING);
  }

  /**
   * Create name key given a name.
   *
   * @param name name to create key for
   * @return generated key
   */
  public int setName(final String name, final StorageEngineWriter storageEngineWriter) {
    assert name != null;
    assert storageEngineWriter != null;

    final int key = probe(name, name.hashCode());
    final NameEntry previousEntry = nameMap.get(key);

    if (previousEntry == null) {
      // Encoding is paid exactly once per distinct dictionary entry. ClickBench repeats the same
      // 105 keys for every row; encoding before lookup allocated a byte[] for every field of every
      // row even though only the first occurrence needs stored bytes.
      createEntry(key, name, 1, storageEngineWriter);

      return key;
    } else {
      countNameMapping.put(key, Math.incrementExact(countNameMapping.get(key)));

      final long nodeKey = countNodeMap.get(key);

      final HashCountEntryNode hashCountEntryNode =
          storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.NAME, indexNumber);
      hashCountEntryNode.incrementValue();

      return key;
    }
  }

  /**
   * Resolve the key {@code name} owns, without storing it or counting an occurrence.
   *
   * <p>
   * Returns the key an already-stored name was given, or the key {@link #setName} would assign to it
   * next — the two agree because both walk the same probe chain.
   *
   * @param name the name to resolve, never {@code null}
   * @return the key for the name
   */
  public int keyForName(final String name) {
    assert name != null;
    return probe(name, name.hashCode());
  }

  /**
   * Give {@code name} a key without counting an occurrence. A name without an entry gets one with the
   * count 0, so that no other name can take the key before the first record with the name counts it.
   *
   * @param name the name, never {@code null}
   * @param storageEngineWriter the writer for the two records of a new entry
   * @return the key of the name
   */
  public int reserveName(final String name, final StorageEngineWriter storageEngineWriter) {
    assert name != null;
    assert storageEngineWriter != null;
    final int key = probe(name, name.hashCode());
    if (!nameMap.containsKey(key)) {
      createEntry(key, name, 0, storageEngineWriter);
    }
    return key;
  }

  /**
   * Rebuild one occurrence in an import-owned name namespace. The explicit binding preserves
   * collision assignments used by persisted document hashes; ordinary inserts still use probing.
   * {@link #importKeptNames} has to follow for each revision, so that every walk reaches its name.
   *
   * @param key the key the name has in the source
   * @param name the name
   * @param writer the writer of the copy
   */
  public void importName(final int key, final String name, final StorageEngineWriter writer) {
    Objects.requireNonNull(name);
    Objects.requireNonNull(writer);
    if (key == NO_NAME_KEY) {
      throw new IllegalArgumentException("The no-name sentinel cannot be imported");
    }
    final NameEntry existing = nameMap.get(key);
    if (existing != null) {
      if (existing.string().equals(name)) {
        addCount(key, 1, writer);
        return;
      }
      if (countNameMapping.get(key) != 0) {
        throw new IllegalStateException("Conflicting imported name binding at " + key);
      }
      // A revert gave the key of a removed name to another one, which the source says by the binding.
      removeEntry(key, writer);
    }
    createEntry(key, name, 1, writer);
  }

  private void createEntry(final int key, final String name, final long count, final StorageEngineWriter writer) {
    // First, because it refuses a name that has no exact form (TXN-921) before anything has changed.
    final byte[] encoded = Utf8.encode(name);
    final long entryKey = Math.addExact(maxNodeKey, 1);
    final long countKey = Math.addExact(entryKey, 1);
    writer.createRecord(new HashEntryNode(entryKey, key, name), IndexType.NAME, indexNumber);
    writer.createRecord(new HashCountEntryNode(countKey, count), IndexType.NAME, indexNumber);
    maxNodeKey = countKey;
    countNodeMap.put(key, countKey);
    nameMap.put(key, new NameEntry(name, encoded));
    countNameMapping.put(key, count);
  }

  private void removeEntry(final int key, final StorageEngineWriter writer) {
    nameMap.remove(key);
    countNameMapping.remove(key);
    final long countNodeKey = countNodeMap.remove(key);
    writer.removeRecord(countNodeKey - 1, IndexType.NAME, indexNumber);
    writer.removeRecord(countNodeKey, IndexType.NAME, indexNumber);
  }

  /** The kept entries of removed names (FMT-503), by ascending key. O(live). */
  public Int2ObjectSortedMap<String> keptNames() {
    final var kept = new Int2ObjectRBTreeMap<String>();
    for (final var entry : Int2LongMaps.fastIterable(countNameMapping)) {
      if (entry.getLongValue() == 0) {
        kept.put(entry.getIntKey(), nameMap.get(entry.getIntKey()).string());
      }
    }
    return kept;
  }

  /**
   * Make the kept entries those of an imported revision, after its names were imported. Which entries
   * stay depends on the edits in between, which an importer does not see. O(live).
   *
   * @param kept the names of the kept entries by key
   * @param writer the writer
   * @throws IllegalStateException if an entry of {@code kept} is one that FMT-503 does not keep, or
   *         if a name of the revision is not found by a walk from its hash
   */
  public void importKeptNames(final Int2ObjectMap<String> kept, final StorageEngineWriter writer) {
    Objects.requireNonNull(kept);
    Objects.requireNonNull(writer);
    for (final var entry : keptNames().int2ObjectEntrySet()) {
      if (!entry.getValue().equals(kept.get(entry.getIntKey()))) {
        removeEntry(entry.getIntKey(), writer);
      }
    }
    for (final var entry : kept.int2ObjectEntrySet()) {
      final int key = entry.getIntKey();
      if (!nameMap.containsKey(key)) {
        createEntry(key, entry.getValue(), 0, writer);
      } else if (countNameMapping.get(key) != 0) {
        throw new IllegalStateException("The name key " + key + " is in use, so it belongs to no removed name");
      }
    }
    for (final var entry : Int2ObjectMaps.fastIterable(nameMap)) {
      final int key = entry.getIntKey();
      if (key == NO_NAME_KEY || probe(entry.getValue().string(), entry.getValue().string().hashCode()) != key) {
        throw new IllegalStateException("The name '" + entry.getValue().string() + "' is not found at its key " + key);
      }
      if (countNameMapping.get(key) == 0 && !nameMap.containsKey(nextKey(key))) {
        throw new IllegalStateException("The name key " + key + " is free, because no name stands behind it");
      }
    }
  }

  /**
   * Adds {@code delta} occurrences to an EXISTING interned name's count in one touch — the batched
   * form of the per-occurrence increment in {@link #setName}: one
   * {@code prepareRecordForModification} on the shared count record instead of {@code delta} of them.
   * The parallel bulk importer accumulates per-chunk occurrence deltas and applies them at the
   * pre-rotation flush point (the same point path-reference deltas use), so the count pages stay hot
   * in the intent log across async flush epochs.
   *
   * @param key the name key returned by {@link #setName}/{@link #keyForName}; must be interned
   * @param delta how many additional occurrences to record; must be positive
   * @param storageEngineWriter the writer for the count-record modification
   */
  public void addCount(final int key, final long delta, final StorageEngineWriter storageEngineWriter) {
    if (delta <= 0) {
      throw new IllegalArgumentException("delta must be positive: " + delta);
    }
    if (!countNameMapping.containsKey(key)) {
      throw new IllegalArgumentException("name key " + key + " is not interned; addCount only batches EXISTING names");
    }
    countNameMapping.put(key, Math.addExact(countNameMapping.get(key), delta));
    final long nodeKey = countNodeMap.get(key);
    final HashCountEntryNode hashCountEntryNode =
        storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.NAME, indexNumber);
    hashCountEntryNode.incrementValueBy(delta);
  }

  /**
   * Find the slot {@code name} owns, walking the linear probe chain from its hash: the first slot
   * holding exactly these bytes, or — if the name is not stored — the first free slot at which it
   * should be inserted.
   *
   * <p>
   * The chain has to be walked on BOTH outcomes. Only the primary slot used to be examined, so a name
   * that lost a hash collision was never recognised again: every later occurrence fell through to
   * "first free slot" and got a brand new entry. Measured on
   * {@code [{"Aa":1,"BB":2},{"Aa":3,"BB":4},{"Aa":5,"BB":6}]} — {@code "Aa"} and {@code "BB"} both
   * hash to 2112 — the three {@code BB} records were assigned keys 2113, 2114 and 2115, i.e. three
   * dictionary entries (six persisted records) for one name, each counted once, and no two records of
   * the same field agreeing on a key.
   *
   * <p>
   * A key is persisted in every record that carries the name, so entries can be neither shifted nor
   * renumbered when a name goes. {@link #removeName} therefore leaves no free key in front of an
   * entry that a walk could need to reach. The entry of a removed name still belongs to that name: it
   * comes back to life with the next occurrence and is never given to another one.
   *
   * @param name the name to locate
   * @param hash {@code String.hashCode()} of the name, the head of its probe chain
   * @return the key the name owns, occupied or free
   */
  private int probe(final String name, final int hash) {
    int key = firstKey(hash);
    // Bound the walk by the table's population: a full pass means every slot is taken, and the
    // dictionary cannot hold another name.
    for (int probed = 0, live = nameMap.size(); probed <= live; probed++) {
      final NameEntry stored = nameMap.get(key);
      if (stored == null || stored.string().equals(name)) {
        return key;
      }
      key = nextKey(key);
    }

    throw new IllegalStateException("Name dictionary " + indexNumber + " is full; cannot store '" + name + "'.");
  }

  /**
   * Get the name for the key. A removed name whose entry is kept (FMT-503) is still returned.
   *
   * @param key the key to look up
   * @return the string the key maps to, or {@code null} if no mapping exists
   */
  public String getName(final int key) {
    final NameEntry entry = nameMap.get(key);
    return entry == null
        ? null
        : entry.string();
  }

  /**
   * Get the number of nodes with the same name.
   *
   * @param key the key to lookup
   * @return number of nodes with the same name
   */
  public long getCount(final int key) {
    return countNameMapping.get(key);
  }

  /**
   * Get the name for the key.
   *
   * @param key the key to look up
   * @return the byte-array representing the string the key maps to
   */
  public byte[] getRawName(final int key) {
    final NameEntry entry = nameMap.get(key);
    return entry == null
        ? null
        : entry.bytes();
  }

  /**
   * The hash of a name's text, which the hashes of the records with this name cover (TXN-909).
   *
   * @param key the key of the name
   * @return the XXH3-64 of its UTF-8 bytes
   * @throws IllegalStateException if the dictionary has no such key
   */
  public long getNameHash(final int key) {
    final NameEntry entry = nameMap.get(key);
    if (entry == null) {
      throw new IllegalStateException("Name dictionary " + indexNumber + " has no name with the key " + key);
    }
    return NameHash.ofText(entry.bytes());
  }

  /**
   * Get a new instance.
   *
   * @return new instance of {@link Names}
   */
  public static Names getInstance(final int indexNumber) {
    return new Names(indexNumber);
  }

  /**
   * Clone an instance.
   *
   * @return cloned index
   */
  public static Names fromStorage(final StorageEngineReader readOnlyPageTrx, final int indexNumber,
      final long maxNodeKey) {
    return new Names(readOnlyPageTrx, indexNumber, maxNodeKey);
  }

  /**
   * Reconstruct from storage using the persisted set of live entry node-keys (O(live)). Falls back to
   * the full {@code 1..maxNodeKey} scan when {@code liveEntryNodeKeys} is null (no persisted set).
   *
   * @param readOnlyPageTrx the reader
   * @param indexNumber the dictionary offset
   * @param maxNodeKey the high-water mark
   * @param liveEntryNodeKeys live entry node-keys persisted in the NamePage, or null to scan
   * @return the reconstructed dictionary
   */
  public static Names fromStorage(final StorageEngineReader readOnlyPageTrx, final int indexNumber,
      final long maxNodeKey, final @Nullable Roaring64Bitmap liveEntryNodeKeys) {
    if (liveEntryNodeKeys == null) {
      return new Names(readOnlyPageTrx, indexNumber, maxNodeKey);
    }
    return new Names(readOnlyPageTrx, indexNumber, maxNodeKey, liveEntryNodeKeys);
  }

  /**
   * Copy method.
   *
   * @param names the names to copy
   * @return new instance with copied fields
   */
  public static Names copy(final Names names) {
    return new Names(names);
  }
}
