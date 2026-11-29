package io.sirix.access.trx.page;

/** Benchmark-only access to the existing package-private storage-epoch test seam. */
public final class StorageEpochBenchmarkSupport {
  private StorageEpochBenchmarkSupport() {
  }

  /** Sets the test bound (zero restores the default) and returns the effective page threshold. */
  public static int setBound(final int pages) {
    NodeStorageEngineWriter.setStorageEpochLogEntryCountForTesting(pages);
    return Math.max(NodeStorageEngineWriter.MAX_ASYNC_FLUSH_LOG_ENTRY_COUNT,
        NodeStorageEngineWriter.storageEpochLogEntryCount());
  }
}
