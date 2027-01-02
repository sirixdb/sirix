/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.api.NodeTrx;

/**
 * Test access to the plain-transaction storage-epoch bound and the epochs a transaction has
 * rotated, for tests outside this package ({@link NodeStorageEngineWriter} is package-private).
 */
public final class StorageEpochTestSupport {

  /** The async-flush import bound, the smallest bound a plain transaction accepts. */
  public static final int IMPORT_BOUND = NodeStorageEngineWriter.MAX_ASYNC_FLUSH_LOG_ENTRY_COUNT;

  private StorageEpochTestSupport() {}

  /**
   * A positive value bounds the live intent log of plain transactions at that many pages; {@code 0}
   * restores.
   */
  public static void setPlainTransactionBound(final int pages) {
    NodeStorageEngineWriter.setStorageEpochLogEntryCountForTesting(pages);
  }

  /**
   * Whether a flush writes long values ahead of the commit. If not, as with storage that cannot do
   * so, their pages stay in the log up to the commit.
   */
  public static void setLongValuesAheadOfTheCommit(final boolean ahead) {
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = ahead;
  }

  /** Live entries of the transaction's intent log. */
  public static int liveLogEntries(final NodeTrx trx) {
    return ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).getLog().liveEntryCount();
  }

  /** Index leaves the transaction holds in memory and could write out (TXN-710). */
  public static int indexLeavesInMemory(final NodeTrx trx) {
    return ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).getLog().parkableHOTLeafCount();
  }

  /** Index leaves the transaction has written out and not read again (TXN-710). */
  public static int parkedIndexLeaves(final NodeTrx trx) {
    return ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).getLog().parkedHOTLeafCount();
  }

  /** Flush, and write every changed index leaf out as a flush does that finds too many (TXN-710). */
  public static void parkIndexLeaves(final NodeTrx trx) {
    flush(trx);
    ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).getLog().parkHOTLeaves();
  }

  /**
   * Write out the changed pages of the document as a flush does that leaves the index leaves in
   * memory.
   */
  public static void flush(final NodeTrx trx) {
    final NodeStorageEngineWriter writer = (NodeStorageEngineWriter) trx.getStorageEngineWriter();
    writer.asyncFlushStorageEpoch();
    writer.awaitPendingAsyncFlush();
  }

  /**
   * Start to write out the changed pages in the background, as a transaction does before a change.
   */
  public static void startFlush(final NodeTrx trx) {
    ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).asyncFlushStorageEpoch();
  }

  /** Storage epochs the transaction has rotated so far (its intent-log generation). */
  public static int rotatedEpochs(final NodeTrx trx) {
    return ((NodeStorageEngineWriter) trx.getStorageEngineWriter()).getLog().getCurrentGeneration();
  }

  /** Reset the process-wide record-capture counters below. */
  public static void resetRecordCaptureCounters() {
    WriterRecordSnapshot.resetCounters();
    NodeStorageEngineWriter.DURABLE_DOCUMENT_RECORD_READS.reset();
  }

  /** Document records served from a capture after their page had been written out. */
  public static long capturedRecordHits() {
    return WriterRecordSnapshot.hitCount() + WriterRecordSnapshot.tombstoneHitCount();
  }

  /** Document record reads that went to a page the transaction had already written out. */
  public static long durableDocumentRecordReads() {
    return NodeStorageEngineWriter.DURABLE_DOCUMENT_RECORD_READS.sum();
  }

}
