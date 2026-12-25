/*
 * Copyright (c) 2018, Sirix
 * <p>
 * All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 * * Redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer.
 * * Redistributions in binary form must reproduce the above copyright
 * notice, this list of conditions and the following disclaimer in the
 * documentation and/or other materials provided with the distribution.
 * * Neither the name of the <organization> nor the
 * names of its contributors may be used to endorse or promote products
 * derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseType;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.IndexController;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.cache.BufferManager;
import io.sirix.access.trx.node.xml.XmlResourceSessionImpl;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.io.Writer;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

/**
 * Page transaction factory.
 *
 * @author Johannes Lichtenberger <a href="mailto:lichtenberger.johannes@gmail.com">mail</a>
 */
public final class StorageEngineWriterFactory {

  /**
   * Terminal shutdown of the shared snapshot append and serialization workers for this engine.
   *
   * <p>
   * The runtime owner must first stop writer admission and close every write transaction. This hook
   * waits for append work before retiring its serialization pool. It is not ordinary database close,
   * does not release global caches/allocators, and cannot be followed by opening new writers in the
   * same JVM/native isolate. The native runtime owner supplies the remaining lifecycle gates.
   */
  public static void shutdownSharedExecutors() {
    NodeStorageEngineWriter.shutdownSharedExecutors();
  }

  private final DatabaseType databaseType;

  public StorageEngineWriterFactory(final DatabaseType databaseType) {
    this.databaseType = databaseType;
  }

  /**
   * Create a storage engine writer.
   *
   * @param resourceSession {@link XmlResourceSessionImpl} this storage engine writer is bound to
   * @param uberPage root of revision
   * @param writer writer where this transaction should write to
   * @param trxId the transaction ID
   * @param representRevision revision represent
   * @param lastStoredRevision last stored revision
   * @param isBoundToNodeTrx {@code true} if this storage engine writer will be bound to a node trx,
   *        {@code false} otherwise
   */
  public StorageEngineWriter createStorageEngineWriter(
      final InternalResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession,
      final UberPage uberPage, final Writer writer, final int trxId, final int representRevision,
      final int lastStoredRevision, final int lastCommitedRevision, final boolean isBoundToNodeTrx,
      final BufferManager bufferManager) {
    TransactionIntentLog log = null;
    NodeStorageEngineReader storageEngineReader = null;
    try {
      final ResourceConfiguration resourceConfig = resourceSession.getResourceConfig();
      final boolean usePathSummary = resourceConfig.withPathSummary;
      final TransactionIntentLogFactory logFactory = new TransactionIntentLogFactoryImpl();
      log = logFactory.createTrxIntentLog(bufferManager, resourceConfig);

      // Create revision tree if needed. Note: This must happen before the storage engine reader is
      // created.
      if (uberPage.isBootstrap()) {
        uberPage.createRevisionTree(log);
      }

      // Storage engine reader.
      storageEngineReader = new NodeStorageEngineReader(trxId, resourceSession, uberPage, representRevision, writer,
          bufferManager, new RevisionRootPageReader(), log);

      // Create new revision root page.
      // The reader has already loaded and integrity-checked the represented root. Reuse that exact
      // image instead of reading/deserializing it twice more while opening every successor writer.
      // Revert still needs the latest root's allocation frontiers, even though its content comes
      // from an older represented revision.
      final RevisionRootPage representedRoot = storageEngineReader.getActualRevisionRootPage();
      final RevisionRootPage lastCommitedRoot = representRevision == lastCommitedRevision
          ? representedRoot
          : storageEngineReader.loadRevRoot(lastCommitedRevision);
      final RevisionRootPage newRevisionRootPage = uberPage.isBootstrap()
          ? representedRoot
          : new RevisionRootPage(representedRoot, lastStoredRevision + 1);
      final IndexController<?, ?> indexController =
          resourceSession.getWtxIndexController(newRevisionRootPage.getRevision());

      resourceSession.restoreIndexCatalogue(representRevision, indexController.getIndexes());

      newRevisionRootPage.setMaxNodeKeyInDocumentIndex(lastCommitedRoot.getMaxNodeKeyInDocumentIndex());
      newRevisionRootPage.setMaxNodeKeyInInChangedNodesIndex(lastCommitedRoot.getMaxNodeKeyInChangedNodesIndex());
      if (!uberPage.isBootstrap()) {
        // TXN-310: the strictly-increasing predecessor is the last committed revision of this
        // timeline. Cloning carries the REPRESENTED revision's timestamp, which is an older,
        // historical value when this writer reverts, so seed the predecessor explicitly.
        newRevisionRootPage.seedPredecessorCommitTimestampMicros(lastCommitedRoot.getRevisionTimestampMicros());
      }
      if (resourceConfig.storeNodeHistory()) {
        newRevisionRootPage.setMaxNodeKeyInRecordToRevisionsIndex(
            lastCommitedRoot.getMaxNodeKeyInRecordToRevisionsIndex());
      }

      final UnchangedContainerPages unchangedContainerPages =
          new UnchangedContainerPages(resourceConfig, representedRoot, newRevisionRootPage);

      // First create revision tree if needed.
      newRevisionRootPage.createDocumentIndexTree(this.databaseType, storageEngineReader, log);
      newRevisionRootPage.createChangedNodesIndexTree(this.databaseType, storageEngineReader, log);

      if (resourceConfig.storeNodeHistory()) {
        newRevisionRootPage.createRecordToRevisionsIndexTree(this.databaseType, storageEngineReader, log);
      }

      if (usePathSummary) {
        // Create path summary tree if needed.
        final PathSummaryPage page = storageEngineReader.getPathSummaryPage(newRevisionRootPage);

        // This writer changes the page in place, so its stored image is taken before anything can.
        unchangedContainerPages.keepStoredImage(newRevisionRootPage.getPathSummaryPageReference(), page);
        page.createPathSummaryTree(this.databaseType, storageEngineReader, 0, log);

        if (log.get(newRevisionRootPage.getPathSummaryPageReference()) == null) {
          log.put(newRevisionRootPage.getPathSummaryPageReference(), PageContainer.getInstance(page, page));
        }
      }

      if (uberPage.isBootstrap()) {
        final NamePage namePage = storageEngineReader.getNamePage(newRevisionRootPage);
        final DeweyIDPage deweyIDPage = storageEngineReader.getDeweyIDPage(newRevisionRootPage);

        if (resourceSession instanceof JsonResourceSession) {
          namePage.createNameDictionaryTree(this.databaseType, storageEngineReader,
              NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET, log);
          deweyIDPage.createIndexTree(this.databaseType, storageEngineReader, log);
        } else if (resourceSession instanceof XmlResourceSession) {
          namePage.createNameDictionaryTree(this.databaseType, storageEngineReader,
              NamePage.ATTRIBUTES_REFERENCE_OFFSET, log);
          namePage.createNameDictionaryTree(this.databaseType, storageEngineReader, NamePage.ELEMENTS_REFERENCE_OFFSET,
              log);
          namePage.createNameDictionaryTree(this.databaseType, storageEngineReader, NamePage.NAMESPACE_REFERENCE_OFFSET,
              log);
          namePage.createNameDictionaryTree(this.databaseType, storageEngineReader,
              NamePage.PROCESSING_INSTRUCTION_REFERENCE_OFFSET, log);
          deweyIDPage.createIndexTree(this.databaseType, storageEngineReader, log);
        } else {
          throw new IllegalStateException("Resource session type not known.");
        }
      } else {
        // Secondary container pages are intentionally absent from the TIL until their first write.
        // NodeStorageEngineWriter.prepareSecondaryIndexPage performs the single, typed first-touch
        // CoW operation. An empty write transaction consequently neither copies nor serializes every
        // secondary-index container in the resource.
        // With Dewey IDs disabled the container cannot change. Keep its durable reference instead
        // of loading and rewriting the same page at every commit.
        if (resourceConfig.areDeweyIDsStored && log.get(newRevisionRootPage.getDeweyIdPageReference()) == null) {
          final Page deweyIDPage = storageEngineReader.getDeweyIDPage(newRevisionRootPage);
          unchangedContainerPages.keepStoredImage(newRevisionRootPage.getDeweyIdPageReference(), deweyIDPage);
          log.put(newRevisionRootPage.getDeweyIdPageReference(), PageContainer.getInstance(deweyIDPage, deweyIDPage));
        }

        final var revisionRootPageReference = new PageReference().setDatabaseId(storageEngineReader.getDatabaseId())
                                                                 .setResourceId(storageEngineReader.getResourceId());
        log.put(revisionRootPageReference, PageContainer.getInstance(newRevisionRootPage, newRevisionRootPage));
        uberPage.setRevisionRootPageReference(revisionRootPageReference);
        uberPage.setRevisionRootPage(newRevisionRootPage);
      }

      return new NodeStorageEngineWriter(writer, log, newRevisionRootPage, storageEngineReader, indexController,
          representRevision, isBoundToNodeTrx, unchangedContainerPages);
    } catch (final RuntimeException | Error failure) {
      // A failed constructor publishes no writer. The factory still owns its reader, TIL and
      // backend; drain each independently so cleanup cannot mask an allocation/I/O failure.
      closeAfterConstructionFailure(storageEngineReader, failure);
      closeAfterConstructionFailure(log, failure);
      closeAfterConstructionFailure(writer, failure);
      throw failure;
    }
  }


  @SuppressWarnings("ReferenceEquality")
  private static void closeAfterConstructionFailure(final @Nullable AutoCloseable owner, final Throwable failure) {
    if (owner == null) {
      return;
    }
    try {
      owner.close();
    } catch (final Throwable cleanupFailure) {
      // Self-suppression is defined by identity, even if a Throwable overrides equals().
      if (cleanupFailure != failure) {
        try {
          failure.addSuppressed(cleanupFailure);
        } catch (final Throwable ignored) {
          // Suppression is diagnostic; allocation failure must remain the primary cause.
        }
      }
    }
  }
}
