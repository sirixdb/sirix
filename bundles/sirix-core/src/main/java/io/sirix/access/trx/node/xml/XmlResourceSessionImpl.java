/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access.trx.node.xml;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ResourceStore;
import io.sirix.access.User;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.RecordToRevisionsIndex;
import io.sirix.access.trx.page.StorageEngineWriterFactory;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.index.path.summary.PathSummaryWriter;
import io.sirix.io.IOStorage;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.page.UberPage;

import java.time.Duration;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Semaphore;
import io.sirix.access.trx.node.TransactionExecutionLock;

/**
 * Provides node transactions on different revisions of XML resources.
 */
public final class XmlResourceSessionImpl extends AbstractResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx>
    implements XmlResourceSession, InternalResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> {

  /** See {@code JsonResourceSessionImpl.INDEX_CONTROLLER_CACHE_SIZE}. */
  private static final int INDEX_CONTROLLER_CACHE_SIZE = 1024;

  private final ConcurrentMap<Integer, XmlIndexController> rtxIndexControllers;
  private final ConcurrentMap<Integer, XmlIndexController> wtxIndexControllers;

  /**
   * Package private constructor.
   *
   * @param resourceStore the resource store with which this manager has been created
   * @param resourceConf {@link DatabaseConfiguration} for general setting about the storage
   * @param bufferManager the cache of in-memory pages shared amongst all node transactions
   * @param storage the storage itself, used for I/O
   * @param uberPage the UberPage, which is the main entry point into a resource
   * @param writeLock the write lock, which ensures, that only a single read-write transaction is
   *        opened on a resource
   * @param user a user, which interacts with SirixDB, might be {@code null}
   * @param storageEngineWriterFactory A factory that creates new {@link StorageEngineWriter}
   *        instances.
   */
  public XmlResourceSessionImpl(final ResourceStore<XmlResourceSession> resourceStore,
      final ResourceConfiguration resourceConf, final BufferManager bufferManager, final IOStorage storage,
      final UberPage uberPage, final Semaphore writeLock, final User user,
      final StorageEngineWriterFactory storageEngineWriterFactory) {

    super(resourceStore, resourceConf, bufferManager, storage, uberPage, writeLock, user, storageEngineWriterFactory);

    rtxIndexControllers =
        Caffeine.newBuilder().maximumSize(INDEX_CONTROLLER_CACHE_SIZE).<Integer, XmlIndexController>build().asMap();
    wtxIndexControllers =
        Caffeine.newBuilder().maximumSize(INDEX_CONTROLLER_CACHE_SIZE).<Integer, XmlIndexController>build().asMap();
  }

  private XmlResourceSessionImpl(final XmlResourceSessionImpl sharedSession,
      final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore,
      final User user) {
    super(sharedSession, resourceStore, user);
    rtxIndexControllers = sharedSession.rtxIndexControllers;
    wtxIndexControllers = sharedSession.wtxIndexControllers;
  }

  @Override
  protected XmlResourceSession createUserSession(
      final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore,
      final User user) {
    return new XmlResourceSessionImpl(this, resourceStore, user);
  }

  @Override
  public XmlNodeReadOnlyTrx createNodeReadOnlyTrx(int nodeTrxId, StorageEngineReader storageEngineReader,
      Node documentNode) {

    return new XmlNodeReadOnlyTrxImpl(this, nodeTrxId, storageEngineReader, (ImmutableXmlNode) documentNode);
  }

  @Override
  public XmlNodeTrx createNodeReadWriteTrx(int nodeTrxId, StorageEngineWriter storageEngineWriter, int maxNodeCount,
      Duration autoCommitDelay, Node documentNode, AfterCommitState afterCommitState) {
    // The node read-only transaction.
    final InternalXmlNodeReadOnlyTrx nodeReadTrx =
        new XmlNodeReadOnlyTrxImpl(this, nodeTrxId, storageEngineWriter, (ImmutableXmlNode) documentNode);

    // Node factory.
    final XmlNodeFactory nodeFactory =
        new XmlNodeFactoryImpl(this.getResourceConfig().nodeHashFunction, storageEngineWriter);

    // Path summary.
    final boolean buildPathSummary = getResourceConfig().withPathSummary;
    final PathSummaryWriter<XmlNodeReadOnlyTrx> pathSummaryWriter;
    if (buildPathSummary) {
      pathSummaryWriter = new PathSummaryWriter<>(storageEngineWriter, this, nodeFactory, nodeReadTrx);
    } else {
      pathSummaryWriter = null;
    }
    // Synchronize commit and other public methods if needed.
    final var isAutoCommitting = maxNodeCount > 0 || !autoCommitDelay.isZero();
    final var transactionLock = isAutoCommitting
        ? new TransactionExecutionLock()
        : null;
    final var resourceConfig = getResourceConfig();
    return new XmlNodeTrxImpl(this, nodeReadTrx, pathSummaryWriter, maxNodeCount, transactionLock, autoCommitDelay,
        new XmlNodeHashing(resourceConfig, nodeReadTrx, storageEngineWriter), nodeFactory, afterCommitState,
        new RecordToRevisionsIndex(storageEngineWriter));
  }

  @SuppressWarnings("unchecked")
  @Override
  public XmlIndexController getRtxIndexController(final int revision) {
    return rtxIndexControllers.computeIfAbsent(revision, _ -> createIndexController(revision));
  }

  @SuppressWarnings("unchecked")
  @Override
  public XmlIndexController getWtxIndexController(final int revision) {
    ResourceAccessScope.checkWrite(this);
    return wtxIndexControllers.computeIfAbsent(revision, _ -> createIndexController(revision));
  }

  @Override
  protected void invalidateIndexControllers(final int firstRevision) {
    rtxIndexControllers.keySet().removeIf(revision -> revision >= firstRevision);
    wtxIndexControllers.keySet().removeIf(revision -> revision >= firstRevision);
  }

  private XmlIndexController createIndexController(int revision) {
    final var controller = new XmlIndexController();
    initializeIndexController(revision, controller);
    return controller;
  }

  /**
   * The XML writer records no record-to-revisions index, whatever {@code storeNodeHistory} says, so
   * an XML resource has no stored node history and its history scans visit every revision (VER-207).
   */
  @Override
  public boolean storesNodeHistory() {
    return false;
  }
}
