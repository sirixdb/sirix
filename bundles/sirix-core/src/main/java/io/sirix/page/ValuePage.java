/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseType;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Cache;
import io.sirix.cache.GlobalDictionaryRecordCacheKey;
import io.sirix.index.IndexType;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.FsstSymbolTableNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.interfaces.IndexRootPage;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The dictionaries of a resource that do not hold names (FMT-274). Each is a <em>sub-trie</em>, a
 * keyed trie of record pages with index type {@link IndexType#VALUE}, and has the same number in
 * JSON and XML.
 *
 * <p>
 * A resource that uses none of them has no such page. Records are therefore looked up and added
 * through a reader or a writer and not through an instance: the static methods below find the page
 * of the revision, and only those that add a record ask the writer for its private copy of it
 * ({@link StorageEngineWriter#prepareValuePage()}). Looking something up never makes a commit write
 * the page (FMT-275).
 */
public final class ValuePage implements IndexRootPage {

  /** The sub-trie with the symbol tables that compress texts of document pages. */
  public static final int SYMBOL_TABLES = 0;

  /** The sub-trie with the whole text values of projections (FMT-307). */
  public static final int PROJECTION_VALUES = 1;

  /** The sub-tries that this version knows are those below this number. */
  public static final int SUB_TRIES = 2;

  /** The low seven bits of an octet of a varint. */
  private static final int VARINT_PAYLOAD = 0x7F;

  /** The last octet of a varint of 63 bits starts at this bit. */
  private static final int LAST_VARINT_SHIFT = 56;

  /** The root of each sub-trie, {@code null} for one that is absent. */
  private final @Nullable PageReference[] roots;

  /** The largest key that was given out in each sub-trie. */
  private final long[] largestKeys;

  /** The levels of indirect pages above the record pages of each sub-trie. */
  private final int[] heights;

  /** A page without a sub-trie. It cannot be stored before it has one. */
  public ValuePage() {
    roots = new PageReference[SUB_TRIES];
    largestKeys = new long[SUB_TRIES];
    heights = new int[SUB_TRIES];
  }

  /**
   * A private copy of a stored page for the writer of a new revision.
   *
   * @param stored the page of the older revision, which this copy shares nothing with
   */
  public ValuePage(final ValuePage stored) {
    roots = new PageReference[SUB_TRIES];
    for (int subTrie = 0; subTrie < SUB_TRIES; subTrie++) {
      final PageReference root = stored.roots[subTrie];
      roots[subTrie] = root == null
          ? null
          : new PageReference(root);
    }
    largestKeys = stored.largestKeys.clone();
    heights = stored.heights.clone();
  }

  // ---------------------------------------------------------------------------------------------
  // Symbol tables
  // ---------------------------------------------------------------------------------------------

  /**
   * Read a symbol table.
   *
   * @param id the number that a page names the table by
   * @param reader the reader of the revision
   * @return the stored table, or {@code null} if the revision has none with this number
   * @throws IllegalArgumentException if {@code id} is not positive
   */
  public static byte @Nullable [] symbolTable(final long id, final StorageEngineReader reader) {
    requireKey(id);
    final DataRecord record = reader.getRecord(id, IndexType.VALUE, SYMBOL_TABLES);
    if (record == null) {
      return null;
    }
    if (!(record instanceof final FsstSymbolTableNode table)) {
      throw new IllegalStateException("Record " + id + " among the symbol tables is a " + record.getKind());
    }
    return table.getTable();
  }

  /**
   * Add a symbol table. A table is never overwritten: the compressed texts of every older page can
   * only be read with exactly the table they were written with (FMT-275).
   *
   * @param table the table; a page without compression names none, so an empty one is refused
   * @param writer the writer of the revision
   * @return the number of the table: positive, and larger than that of every table before it
   */
  public static long addSymbolTable(final byte[] table, final StorageEngineWriter writer) {
    requireNonNull(table);
    if (table.length == 0) {
      throw new IllegalArgumentException("An empty symbol table; pages without compression name none instead");
    }
    final long id = writer.prepareValuePage().reserveKeys(SYMBOL_TABLES, 1, writer);
    // Not createRecord: that takes a key of its own for the page it files the record on, and a record
    // is found under the key it carries.
    writer.persistRecord(new FsstSymbolTableNode(id, table), IndexType.VALUE, SYMBOL_TABLES);
    return id;
  }

  /**
   * The number of the symbol table that was added last.
   *
   * @param page the page of the revision, or {@code null} if it has none
   * @return the number, or 0 if no table was ever added
   */
  public static long latestSymbolTable(final @Nullable ValuePage page) {
    return page == null
        ? 0
        : page.largestKeys[SYMBOL_TABLES];
  }

  // ---------------------------------------------------------------------------------------------
  // Whole text values of projections
  // ---------------------------------------------------------------------------------------------

  /**
   * Read one record of the value dictionaries of projections: a header, a node of an index or a block
   * of values. One record at a time, because a column can have millions of values.
   *
   * <p>
   * A reader keeps the record in a cache that is shared by the transactions of a revision. The key of
   * the cache names the revision, since a key alone has another meaning after a revert or a
   * truncation, and the header of a dictionary is rewritten under its key. A writer neither reads nor
   * fills that cache: its revision number does not stand for a content before the commit. It has a
   * memo of its own.
   *
   * @param key the key of the record
   * @param reader the reader of the revision
   * @return the record, or {@code null} if the revision has none with this key
   * @throws IllegalArgumentException if {@code key} is not positive
   */
  public static @Nullable DataRecord projectionValue(final long key, final StorageEngineReader reader) {
    requireKey(key);
    final DataRecord own = reader.cachedProjectionDictionaryRecord(key);
    if (own != null) {
      return own;
    }
    if (reader.hasTrxIntentLog()) {
      final DataRecord record = reader.getRecord(key, IndexType.VALUE, PROJECTION_VALUES);
      if (record != null) {
        reader.cacheProjectionDictionaryRecord(key, record);
      }
      return record;
    }
    final GlobalDictionaryRecordCacheKey cacheKey = new GlobalDictionaryRecordCacheKey(reader.getDatabaseId(),
        reader.getResourceId(), reader.getRevisionNumber(), key);
    final Cache<GlobalDictionaryRecordCacheKey, DataRecord> cache =
        reader.getBufferManager().getGlobalDictionaryRecordCache();
    final DataRecord shared = cache.get(cacheKey);
    if (shared != null) {
      return shared;
    }
    final DataRecord record = reader.getRecord(key, IndexType.VALUE, PROJECTION_VALUES);
    if (record != null) {
      reader.cacheProjectionDictionaryRecord(key, record);
      cache.put(cacheKey, record);
    }
    return record;
  }

  /**
   * Store one record of the value dictionaries of projections under the key it carries, which
   * {@link #reserveProjectionValueKeys} gave out.
   *
   * @param record the record
   * @param writer the writer of the revision
   */
  public static void putProjectionValue(final DataRecord record, final StorageEngineWriter writer) {
    final long key = requireKey(record.getNodeKey());
    // Before the record is stored: the header of a dictionary is rewritten under its key.
    writer.evictProjectionDictionaryRecord(key);
    writer.getBufferManager()
          .getGlobalDictionaryRecordCache()
          .remove(new GlobalDictionaryRecordCacheKey(writer.getDatabaseId(), writer.getResourceId(),
              writer.getRevisionNumber(), key));
    if (key > writer.prepareValuePage().largestKeys[PROJECTION_VALUES]) {
      throw new IllegalArgumentException("Key " + key + " was not given out");
    }
    writer.persistRecord(record, IndexType.VALUE, PROJECTION_VALUES);
  }

  /**
   * Give out keys for records of the value dictionaries of projections, one behind the other. A key
   * is never given out again within the history that a revision reaches: a rebuilt dictionary takes
   * new keys, since older revisions read the old ones.
   *
   * @param count how many keys
   * @param writer the writer of the revision
   * @return the first of the keys
   * @throws IllegalArgumentException if {@code count} is not positive
   */
  public static long reserveProjectionValueKeys(final long count, final StorageEngineWriter writer) {
    if (count <= 0) {
      throw new IllegalArgumentException("must reserve a positive number of keys, got " + count);
    }
    return writer.prepareValuePage().reserveKeys(PROJECTION_VALUES, count, writer);
  }

  /**
   * Whether a revision has whole text values of projections.
   *
   * @param page the page of the revision, or {@code null} if it has none
   */
  public static boolean hasProjectionValues(final @Nullable ValuePage page) {
    return page != null && page.roots[PROJECTION_VALUES] != null;
  }

  private static long requireKey(final long key) {
    if (key <= 0) {
      throw new IllegalArgumentException("The key of a record below the value page must be positive, got " + key);
    }
    return key;
  }

  // ---------------------------------------------------------------------------------------------
  // Sub-tries
  // ---------------------------------------------------------------------------------------------

  /**
   * Give out keys. The first ones make the sub-trie, so a sub-trie is there exactly if it has a key.
   */
  private long reserveKeys(final int subTrie, final long count, final StorageEngineWriter writer) {
    final long first = largestKeys[subTrie] + 1;
    final long last = Math.addExact(largestKeys[subTrie], count);
    if (roots[subTrie] == null) {
      final PageReference root =
          new PageReference().setDatabaseId(writer.getDatabaseId()).setResourceId(writer.getResourceId());
      final DatabaseType databaseType = writer.getResourceSession() instanceof JsonResourceSession
          ? DatabaseType.JSON
          : DatabaseType.XML;
      PageUtils.createKeyedTrie(databaseType, root, IndexType.VALUE, writer, writer.getLog());
      roots[subTrie] = root;
    }
    largestKeys[subTrie] = last;
    return first;
  }

  /**
   * The root of a sub-trie.
   *
   * @param subTrie the number of the sub-trie
   * @return its reference, or {@code null} if the sub-trie is absent
   */
  public @Nullable PageReference getSubTrieReference(final int subTrie) {
    return roots[subTrie];
  }

  /** Put a new indirect page above the root of a sub-trie. */
  public void growSubTrie(final int subTrie, final PageReference root) {
    if (roots[subTrie] == null) {
      throw new IllegalStateException("Sub-trie " + subTrie + " is absent and cannot grow");
    }
    roots[subTrie] = requireNonNull(root);
  }

  /**
   * The largest key that was given out in a sub-trie.
   *
   * @param subTrie the number of the sub-trie
   * @return the key, or 0 if the sub-trie is absent
   */
  public long getLargestKey(final int subTrie) {
    return largestKeys[subTrie];
  }

  /**
   * The levels of indirect pages above the record pages of a sub-trie.
   *
   * @param subTrie the number of the sub-trie
   */
  public int getHeight(final int subTrie) {
    return heights[subTrie];
  }

  /** Count a new level above a sub-trie and return the number of levels. */
  public int incrementAndGetHeight(final int subTrie) {
    return ++heights[subTrie];
  }

  /** Refuse a number that is not one of a sub-trie of this version. */
  public static void requireSubTrie(final int subTrie) {
    if (subTrie < 0 || subTrie >= SUB_TRIES) {
      throw new IllegalArgumentException(unknownSubTrie(subTrie));
    }
  }

  private static String unknownSubTrie(final int subTrie) {
    return "Unknown sub-trie " + subTrie + " of a value page; this version knows " + SYMBOL_TABLES
        + ", the symbol tables, and " + PROJECTION_VALUES + ", the values of projections";
  }

  // ---------------------------------------------------------------------------------------------
  // Page
  // ---------------------------------------------------------------------------------------------

  @Override
  public List<PageReference> getReferences() {
    final List<PageReference> present = new ArrayList<>(SUB_TRIES);
    for (final PageReference root : roots) {
      if (root != null) {
        present.add(root);
      }
    }
    return present;
  }

  @Override
  public PageReference getOrCreateReference(final int offset) {
    throw new UnsupportedOperationException("The first key of a sub-trie makes its root");
  }

  @Override
  public boolean setOrCreateReference(final int offset, final PageReference pageReference) {
    throw new UnsupportedOperationException("The first key of a sub-trie makes its root");
  }

  @Override
  public String toString() {
    return "ValuePage[symbol tables: " + largestKeys[SYMBOL_TABLES] + ", keys of projection values: "
        + largestKeys[PROJECTION_VALUES] + "]";
  }

  // ---------------------------------------------------------------------------------------------
  // Stored form (FMT-274)
  // ---------------------------------------------------------------------------------------------

  /** Write what follows the envelope. */
  void write(final BytesOut<?> sink) {
    int present = 0;
    long summary = 0;
    for (int subTrie = 0; subTrie < SUB_TRIES; subTrie++) {
      final PageReference root = roots[subTrie];
      if (root != null) {
        present |= 1 << subTrie;
        summary = ReferenceBlock.summarize(summary, root);
      }
    }
    if (present == 0) {
      throw new IllegalStateException("A value page without a sub-trie must not be stored");
    }
    // The bitmap in the form of the revision root. All sub-tries of this version are in its first byte.
    sink.writeShort((short) 1);
    sink.writeByte((byte) present);
    ReferenceBlock.writeHeader(sink, summary);
    for (final PageReference root : roots) {
      if (root != null) {
        ReferenceBlock.writeReference(sink, summary, root);
      }
    }
    for (int subTrie = 0; subTrie < SUB_TRIES; subTrie++) {
      if (roots[subTrie] != null) {
        requireLimits(subTrie, largestKeys[subTrie], heights[subTrie]);
        writeVarint(sink, largestKeys[subTrie]);
        sink.writeByte((byte) heights[subTrie]);
      }
    }
  }

  /** Read what follows the envelope, to the end of the page. */
  static ValuePage read(final BytesIn<?> source) {
    final BitSet present = SerializationType.deserializeBitSet(source);
    if (present.isEmpty()) {
      throw refusal("it has no sub-trie");
    }
    final int unknown = present.nextSetBit(SUB_TRIES);
    if (unknown >= 0) {
      throw refusal(unknownSubTrie(unknown));
    }
    final ValuePage page = new ValuePage();
    final long base = ReferenceBlock.readBase(source);
    final int form = ReferenceBlock.readHashForm(source);
    int seen = 0;
    for (int subTrie = present.nextSetBit(0); subTrie >= 0; subTrie = present.nextSetBit(subTrie + 1)) {
      final PageReference root = new PageReference();
      seen |= ReferenceBlock.readReference(source, base, form, root);
      if (root.getKey() <= 0) {
        throw refusal("sub-trie " + subTrie + " has no stored root");
      }
      page.roots[subTrie] = root;
    }
    ReferenceBlock.finish(base, form, seen);
    for (int subTrie = present.nextSetBit(0); subTrie >= 0; subTrie = present.nextSetBit(subTrie + 1)) {
      final long largestKey = readVarint(source);
      requireRemaining(source);
      final int height = source.readByte() & 0xFF;
      requireLimits(subTrie, largestKey, height);
      page.largestKeys[subTrie] = largestKey;
      page.heights[subTrie] = height;
    }
    if (source.remaining() != 0) {
      throw refusal(source.remaining() + " bytes stand behind its last field");
    }
    return page;
  }

  private static void requireLimits(final int subTrie, final long largestKey, final int height) {
    if (largestKey <= 0) {
      throw refusal("the largest key of sub-trie " + subTrie + " is " + largestKey);
    }
    final int needed = heightFor(largestKey);
    if (height > needed) {
      throw refusal("sub-trie " + subTrie + " has " + height + " levels, and its largest key " + largestKey
          + " needs only " + needed);
    }
  }

  /** The levels of indirect pages that the record page of a key needs above it. */
  private static int heightFor(final long key) {
    int height = 0;
    for (long page = key >>> Constants.INP_REFERENCE_COUNT_EXPONENT; page != 0; page >>>=
        Constants.INP_REFERENCE_COUNT_EXPONENT) {
      height++;
    }
    return height;
  }

  private static void writeVarint(final BytesOut<?> sink, final long value) {
    long rest = value;
    while (rest > VARINT_PAYLOAD) {
      sink.writeByte((byte) (rest | 0x80));
      rest >>>= 7;
    }
    sink.writeByte((byte) rest);
  }

  private static long readVarint(final BytesIn<?> source) {
    long value = 0;
    for (int shift = 0; shift <= LAST_VARINT_SHIFT; shift += 7) {
      requireRemaining(source);
      final int octet = source.readByte() & 0xFF;
      value |= (long) (octet & VARINT_PAYLOAD) << shift;
      if (octet <= VARINT_PAYLOAD) {
        if (octet == 0 && shift != 0) {
          throw refusal("a largest key is not a varint of minimal length");
        }
        return value;
      }
    }
    throw refusal("a largest key has more than 63 bits");
  }

  private static void requireRemaining(final BytesIn<?> source) {
    if (source.remaining() == 0) {
      throw refusal("it ends before its last field");
    }
  }

  private static IllegalStateException refusal(final String reason) {
    return new IllegalStateException("Damaged value page: " + reason);
  }
}
