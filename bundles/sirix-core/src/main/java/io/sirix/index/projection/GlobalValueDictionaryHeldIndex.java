/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.DatabaseType;
import io.sirix.api.StorageEngineWriter;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.page.NamePage;
import org.jspecify.annotations.Nullable;

/**
 * The lookup entries that one column's dictionary still owes its lookup index inside a write
 * transaction (FMT-308).
 *
 * <p>
 * A flush of a transaction adds few values, and their hashes reach most nodes of the lookup index,
 * so adding them at each flush would copy the index at each flush. Maintenance that runs once per
 * flush therefore writes only the values and hands their hashes and ids to this object. It adds
 * them in one pass at the commit, or earlier when they reach their memory budget or when a query
 * inside the transaction opens the projection.
 *
 * <p>
 * While entries are held the stored header has no lookup root, so a lookup through that header gets
 * "unknown" and never a wrong "absent" (FMT-307). The writer itself asks {@link #find} for the held
 * values and {@link #indexed} for the older ones.
 *
 * <p>
 * It belongs to one write transaction and is used by its thread only.
 */
final class GlobalValueDictionaryHeldIndex {

  /** What the first pass of a transaction may hold per column. */
  static final long INITIAL_BUDGET_BYTES = 16L << 20;

  private final int column;
  private final long columnBudgetBytes;
  private final long maximumBudgetBytes;
  /** The dictionary as of its last complete lookup index. */
  private ValueDictionaryHeaderNode indexed;
  private long budgetBytes;
  /** Held values by their id behind {@link #indexed}; {@code null} while nothing is held. */
  private @Nullable GlobalValueDictionaryProbeFront held;

  /**
   * @param indexed header of a dictionary whose lookup index is complete
   * @param columnBudgetBytes the column's dictionary budget, of which held entries get at most half
   */
  GlobalValueDictionaryHeldIndex(final int column, final ValueDictionaryHeaderNode indexed,
      final long columnBudgetBytes) {
    this.column = column;
    this.indexed = indexed;
    this.columnBudgetBytes = columnBudgetBytes;
    maximumBudgetBytes = columnBudgetBytes / 2;
    budgetBytes = Math.min(INITIAL_BUDGET_BYTES, maximumBudgetBytes);
  }

  /** The dictionary that answers for every value {@link #find} does not know. */
  ValueDictionaryHeaderNode indexed() {
    return indexed;
  }

  /** What the held entries may take now. */
  long budgetBytes() {
    return budgetBytes;
  }

  /** What is left of the column's budget for the generation that collects the next values. */
  long generationBudgetBytes() {
    return Math.max(GlobalValueDictionaryWriter.MINIMUM_BUDGET_BYTES, columnBudgetBytes - budgetBytes);
  }

  int heldEntries() {
    return held == null
        ? 0
        : held.entryCount();
  }

  /** The id of a held value, or {@code 0}. */
  int find(final byte[] utf8, final int offset, final int length) {
    if (held == null) {
      return 0;
    }
    final int heldId = held.findId(GlobalValueDictionary.valueHash(utf8, offset, length),
        GlobalValueDictionary.secondaryValueHash(utf8, offset, length), utf8, offset, length);
    return heldId == 0
        ? 0
        : Math.addExact(indexed.getEntryCount(), heldId);
  }

  /** Write the values of {@code generation} and hold their lookup entries. */
  void append(final GlobalValueDictionaryWriter generation, final StorageEngineWriter writer) {
    if (held != null && !held.canHold(generation.entryCount(), generation.valueBytes())) {
      complete(writer);
      budgetBytes = Math.min(maximumBudgetBytes, 2 * budgetBytes);
    }
    if (held == null) {
      held = new GlobalValueDictionaryProbeFront(column, budgetBytes);
    }
    final int heldBefore = held.entryCount();
    final ValueDictionaryHeaderNode base = heldBefore == 0
        ? withLookupRoot(indexed, 0L)
        : readHeader(indexed.getNodeKey(), writer);
    final NamePage namePage = namePage(writer);
    final DatabaseType databaseType = GlobalValueDictionary.databaseTypeOf(writer);
    generation.flushAppend(base, namePage, databaseType, writer, writer.getLog());
    if (held.canHold(generation.entryCount(), generation.valueBytes())) {
      for (int id = 1; id <= generation.entryCount(); id++) {
        held.putDistinctFromWriter(generation.hashAt(id), generation.secondaryHashAt(id), generation, id,
            heldBefore + id);
      }
      return;
    }
    // Values too large for an empty front: nothing is held here, so this generation is its own pass.
    try {
      final ValueDictionaryHeaderNode header = readHeader(indexed.getNodeKey(), writer);
      final long root = GlobalValueDictionaryRadix.appendLookup(indexed.getForwardRootKey(), header.getReverseRootKey(),
          header.getEntryCount(), generation.lookupEntries(indexed.getEntryCount()), namePage, databaseType, writer,
          writer.getLog());
      indexed = putHeader(header, root, namePage, databaseType, writer);
    } catch (final RuntimeException | Error failure) {
      GlobalValueDictionaryWriter.poisonOwningTransaction(writer, failure);
      throw failure;
    }
  }

  /** Add every held entry to the lookup index. Does nothing when none is held. */
  void complete(final StorageEngineWriter writer) {
    final GlobalValueDictionaryProbeFront entries = held;
    if (entries == null) {
      return;
    }
    if (entries.entryCount() == 0) {
      held = null;
      return;
    }
    indexed = addLookup(indexed.getNodeKey(), indexed.getForwardRootKey(), entries, indexed.getEntryCount(), writer);
    held = null;
  }

  private static ValueDictionaryHeaderNode readHeader(final long headerKey, final StorageEngineWriter writer) {
    final ValueDictionaryHeaderNode header = GlobalValueDictionary.header(headerKey, writer);
    if (header == null) {
      throw new IllegalStateException("value dictionary " + headerKey + " has no header");
    }
    return header;
  }

  /**
   * One lookup pass: add all of {@code entries} to the index below {@code forwardRoot} and store the
   * header that names the result.
   *
   * @param headerKey key of the stored header; its value index holds every entry
   * @param idBase the id behind which the front's own ids count
   * @return the header that was stored
   */
  static ValueDictionaryHeaderNode addLookup(final long headerKey, final long forwardRoot,
      final GlobalValueDictionaryProbeFront entries, final int idBase, final StorageEngineWriter writer) {
    try {
      final ValueDictionaryHeaderNode header = readHeader(headerKey, writer);
      final NamePage namePage = namePage(writer);
      final DatabaseType databaseType = GlobalValueDictionary.databaseTypeOf(writer);
      final GlobalValueDictionaryProbeFront.HashOrder order = entries.orderByHash(idBase);
      long root = forwardRoot;
      while (order.nextSlice()) {
        root = GlobalValueDictionaryRadix.appendLookup(root, header.getReverseRootKey(), header.getEntryCount(), order,
            namePage, databaseType, writer, writer.getLog());
      }
      return putHeader(header, root, namePage, databaseType, writer);
    } catch (final RuntimeException | Error failure) {
      GlobalValueDictionaryWriter.poisonOwningTransaction(writer, failure);
      throw failure;
    }
  }

  private static ValueDictionaryHeaderNode putHeader(final ValueDictionaryHeaderNode header, final long forwardRoot,
      final NamePage namePage, final DatabaseType databaseType, final StorageEngineWriter writer) {
    final ValueDictionaryHeaderNode complete = withLookupRoot(header, forwardRoot);
    namePage.putProjectionValueDictionaryRecord(complete, databaseType, writer, writer.getLog());
    return complete;
  }

  private static ValueDictionaryHeaderNode withLookupRoot(final ValueDictionaryHeaderNode header,
      final long forwardRoot) {
    return new ValueDictionaryHeaderNode(header.getNodeKey(), header.getVersion(), header.getEntryCount(), forwardRoot,
        header.getReverseRootKey(), header.getGeneration(), header.getOrderedPrefixCount());
  }

  private static NamePage namePage(final StorageEngineWriter writer) {
    return writer.getNamePage(writer.getActualRevisionRootPage());
  }
}
