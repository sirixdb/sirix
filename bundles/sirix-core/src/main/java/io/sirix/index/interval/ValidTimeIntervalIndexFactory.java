/*
 * [New BSD License]
 * Copyright (c) 2026, SirixDB Contributors
 * All rights reserved.
 */
package io.sirix.index.interval;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.settings.Constants;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.HOTIndexWriter;

/**
 * Constructs the RI-tree and companion evidence stores of a valid-time interval index.
 *
 * <p>
 * Both RI-tree stores (lower/upper) are realised on ONE HOT sub-tree (one {@code indexNumber} =
 * {@code IndexDef#getID()}); a one-byte store discriminator keeps them in disjoint contiguous key
 * ranges (see {@link ValidTimeKey}). The writer factory wires a single
 * {@link HOTIndexWriter}{@code <ValidTimeKey>} into both stores; the reader factory wires a single
 * {@link HOTIndexReader}{@code <ValidTimeKey>}.
 * </p>
 *
 * <p>
 * The persistent {@link OrderedStore} required by the RI-tree is implemented by the canonical HOT
 * trie. The interval and companion trees use separate reference slots in
 * {@link ValidTimeIndexPage}, independent of other index types.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class ValidTimeIntervalIndexFactory {

  private ValidTimeIntervalIndexFactory() {
    throw new AssertionError("May never be instantiated!");
  }

  /** Revisioned posting of intervals that cannot be answered from millisecond endpoints alone. */
  public static HotOrderedStore createVerificationStore(final StorageEngineReader storageEngineReader,
      final int indexNumber) {
    final HOTIndexReader<ValidTimeKey> reader = HOTIndexReader.create(storageEngineReader,
        ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, metadataIndex(indexNumber));
    return new HotOrderedStore(ValidTimeKey.STORE_UNVERIFIED, null, reader);
  }

  /** Read the revisioned record membership of an array or document root without node navigation. */
  public static HotOrderedStore createMembershipStore(final StorageEngineReader storageEngineReader,
      final int indexNumber) {
    return new HotOrderedStore(ValidTimeKey.STORE_MEMBERS, null, HOTIndexReader.create(storageEngineReader,
        ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, metadataIndex(indexNumber)));
  }

  /** Conservative, revisioned order guard for replacing an ordered array iteration by sorted keys. */
  public static HotOrderedStore createOrderStore(final StorageEngineReader storageEngineReader, final int indexNumber) {
    return new HotOrderedStore(ValidTimeKey.STORE_UNORDERED, null, HOTIndexReader.create(storageEngineReader,
        ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, metadataIndex(indexNumber)));
  }

  /** Whether the interval tree and its companion metadata tree both fit in the index page. */
  public static boolean hasMetadataIndex(final int indexNumber) {
    return indexNumber >= 0 && indexNumber < Constants.INP_REFERENCE_COUNT / 2;
  }

  /**
   * The metadata tree uses the high half of the physical id space, leaving the interval tree's key
   * geometry independent of large parent-membership postings. Both trees are revisioned in the same
   * ValidTimeIndexPage and transaction intent log. This is the only definition of the pairing, so
   * every reader of a metadata root resolves it here.
   *
   * @param indexNumber the interval tree's physical id
   * @return the paired metadata tree's physical id
   * @throws IllegalArgumentException if {@code indexNumber} has no paired metadata tree
   */
  public static int metadataIndex(final int indexNumber) {
    if (!hasMetadataIndex(indexNumber)) {
      throw new IllegalArgumentException("Valid-time index id exceeds the paired-tree capacity: " + indexNumber);
    }
    return Constants.INP_REFERENCE_COUNT - 1 - indexNumber;
  }

  /** Build intervals and metadata with independent writers over their respective HOT roots. */
  public static ValidTimeIntervalIndexWriter createIndexWriter(final StorageEngineWriter storageEngineWriter,
      final int indexNumber, final IntervalDomain domain, final String fromField, final String toField) {
    final int metadataIndex = metadataIndex(indexNumber);
    final RelationalIntervalTree tree = createWriterTree(storageEngineWriter, indexNumber, domain);
    final HOTIndexWriter<ValidTimeKey> metadataWriter =
        HOTIndexWriter.create(storageEngineWriter, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, metadataIndex);
    final HOTIndexReader<ValidTimeKey> metadataReader =
        HOTIndexReader.create(storageEngineWriter, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, metadataIndex);
    return new ValidTimeIntervalIndexWriter(tree,
        new HotOrderedStore(ValidTimeKey.STORE_UNVERIFIED, metadataWriter, metadataReader),
        new HotOrderedStore(ValidTimeKey.STORE_MEMBERS, metadataWriter, metadataReader),
        new HotOrderedStore(ValidTimeKey.STORE_UNORDERED, metadataWriter, metadataReader), domain, fromField, toField);
  }

  /**
   * Create a writer-backed RI-tree for index {@code indexNumber}. The same {@link HOTIndexWriter}
   * drives both the lower and the upper store; for in-transaction scans (read-your-writes during a
   * full build) a {@link HOTIndexReader} over the same writer's storage engine is wired into the
   * stores too.
   */
  public static RelationalIntervalTree createWriterTree(final StorageEngineWriter storageEngineWriter,
      final int indexNumber, final IntervalDomain domain) {
    final HOTIndexWriter<ValidTimeKey> writer =
        HOTIndexWriter.create(storageEngineWriter, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, indexNumber);
    // A reader over the writer's storage engine sees the writer's uncommitted (TIL-backed) pages, so
    // delete-then-insert maintenance can find the previously-registered slot within the same trx.
    final HOTIndexReader<ValidTimeKey> reader =
        HOTIndexReader.create(storageEngineWriter, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, indexNumber);
    final OrderedStore lower = new HotOrderedStore(ValidTimeKey.STORE_LOWER, writer, reader);
    final OrderedStore upper = new HotOrderedStore(ValidTimeKey.STORE_UPPER, writer, reader);
    return new RelationalIntervalTree(domain.height(), lower, upper);
  }

  /**
   * Create a read-only RI-tree for index {@code indexNumber} (the query path). Only the lower/upper
   * stores' {@code scan} is exercised, so a single {@link HOTIndexReader} suffices; the stores have
   * no writer.
   */
  public static RelationalIntervalTree createReaderTree(final StorageEngineReader storageEngineReader,
      final int indexNumber, final IntervalDomain domain) {
    final HOTIndexReader<ValidTimeKey> reader =
        HOTIndexReader.create(storageEngineReader, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, indexNumber);
    final OrderedStore lower = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null, reader);
    final OrderedStore upper = new HotOrderedStore(ValidTimeKey.STORE_UPPER, null, reader);
    return new RelationalIntervalTree(domain.height(), lower, upper);
  }
}
