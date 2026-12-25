/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.hot.HOTCommittedPages.StoredPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The history of one HOT index beside a model of it, with TXN-313 checked at every commit.
 *
 * <p>
 * After each operation the whole trie of the open transaction is read, so the set of pages whose
 * content an operation changed is known without asking the writer. A commit must then store exactly
 * the pages with a new content and the pages an operation changed and a later one changed back;
 * every other page keeps its place in the file and its fragment chain.
 * </p>
 */
final class HOTIndexHistory implements AutoCloseable {

  static final String RESOURCE = "resource";

  private final HOTIndexKind kind;
  private final Path databasePath;
  private final Map<Integer, TreeMap<Long, TreeSet<Integer>>> models = new HashMap<>();
  private final Map<Integer, HOTCommittedPages> pages = new HashMap<>();
  /** Every id that was ever touched, so that a removed one is looked up as well. */
  private final Set<Long> ids = new TreeSet<>();
  /** Contents of the base revision which were gone from the trie after some operation. */
  private final Set<String> changed = new HashSet<>();

  private @Nullable Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private @Nullable JsonNodeTrx wtx;
  private @Nullable StorageEngineWriter engine;
  private HOTIndexKind.@Nullable Writer writer;
  private @Nullable HOTLeafEvictionAdversary adversary;
  private @Nullable HOTStoredNodeObserver storedNodes;
  private TreeMap<Long, TreeSet<Integer>> model = new TreeMap<>();
  private HOTCommittedPages base = HOTCommittedPages.none();
  private int head;
  private boolean evicting;
  private boolean smallPostingPages;
  private int autoCommitNodes;
  private AfterCommitState afterCommit = AfterCommitState.KEEP_OPEN;
  /** Leaves the adversary evicted while an operation ran. */
  int evictedLeaves;

  HOTIndexHistory(final Path databasePath, final HOTIndexKind kind, final VersioningType versioning, final int window) {
    this.kind = kind;
    this.databasePath = databasePath;
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    database = Databases.openJsonDatabase(databasePath);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(window)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .build());
    session = database.beginResourceSession(RESOURCE);
    models.put(0, copy(model));
    pages.put(0, base);
  }

  /**
   * The history of a copy of {@code source}'s closed store, or of that store itself, at {@code path}.
   */
  private HOTIndexHistory(final Path path, final HOTIndexHistory source) {
    kind = source.kind;
    databasePath = path;
    head = source.head;
    ids.addAll(source.ids);
    source.models.forEach((revision, entries) -> models.put(revision, copy(entries)));
    pages.putAll(source.pages);
    open();
  }

  /** Close this history and go on from its newest revision with the store at {@code path}. */
  HOTIndexHistory continueAt(final Path path) {
    close();
    return new HOTIndexHistory(path, this);
  }

  /** Whether every unguarded leaf is evicted at every engine call of an operation from now on. */
  HOTIndexHistory evicting(final boolean evict) {
    evicting = evict;
    closeWriter();
    return this;
  }

  /** Whether a few postings get a page of their own from now on. */
  void smallPostingPages(final boolean small) {
    smallPostingPages = small;
    closeWriter();
  }

  /**
   * Run {@code action} before each call of the engine's method {@code call} that an operation of the
   * open transaction makes, or nothing any more for {@code null}.
   */
  void beforeEngineCall(final String call, final @Nullable Consumer<StorageEngineWriter> action) {
    writer();
    storedNodes.before(call, action);
  }

  /** The stored pages that the open writer has read more than once. */
  List<Long> readAgain() {
    writer();
    return storedNodes.readAgain();
  }

  /** Let the transactions from now on commit by themselves after {@code nodes} node changes. */
  HOTIndexHistory autoCommitting(final int nodes, final AfterCommitState state) {
    autoCommitNodes = nodes;
    afterCommit = state;
    return this;
  }

  /** Put many entries as part of the open transaction; what they change is new or not looked at. */
  void load(final Iterable<Long> newIds, final int payload) {
    for (final long id : newIds) {
      writer().put(id, payload);
      remember(id, payload);
    }
    observe();
  }

  void put(final long id, final int payload) {
    operate(() -> writer().put(id, payload));
    remember(id, payload);
  }

  void remove(final long id, final int payload) {
    operate(() -> writer().remove(id, payload));
    ids.add(id);
    final TreeSet<Integer> payloads = model.get(id);
    if (payloads != null) {
      if (kind.postings) {
        payloads.remove(payload);
      } else {
        payloads.clear();
      }
      if (payloads.isEmpty()) {
        model.remove(id);
      }
    }
  }

  private void remember(final long id, final int payload) {
    ids.add(id);
    final TreeSet<Integer> payloads = model.computeIfAbsent(id, key -> new TreeSet<>());
    if (!kind.postings) {
      payloads.clear();
    }
    payloads.add(payload);
  }

  private void operate(final Runnable operation) {
    writer();
    final HOTLeafEvictionAdversary evictor = adversary;
    if (evictor != null) {
      evictor.arm(HOTLeafEvictionAdversary.EVERY_POINT);
    }
    try {
      operation.run();
    } finally {
      if (evictor != null) {
        evictor.disarm();
        evictedLeaves += evictor.evictedLeaves();
      }
    }
    observe();
  }

  private void observe() {
    final StorageEngineWriter open = engine;
    final Set<String> present = HOTCommittedPages.uncommittedContents(open, kind.root(open));
    for (final StoredPage page : base.all()) {
      if (!present.contains(page.content())) {
        changed.add(page.content());
      }
    }
  }

  /** The number of leaves the open transaction sees. */
  int uncommittedLeaves() {
    final StorageEngineReader open = transaction().getStorageEngineWriter();
    return HOTCommittedPages.uncommittedLeaves(open, kind.root(open));
  }

  /** Insert document nodes, which is what an automatic commit counts. */
  void insertNodes(final int count) {
    final JsonNodeTrx open = transaction();
    closeWriter();
    for (int i = 0; i < count; i++) {
      open.moveToDocumentRoot();
      if (open.hasFirstChild()) {
        open.moveToFirstChild();
        open.insertNumberValueAsFirstChild(i);
      } else {
        open.insertArrayAsFirstChild();
      }
    }
    // Automatic commits publish the index as it is now, since no operation runs in between. One in the
    // background may still be on its way.
    final int latest = open.getRevisionNumber() - 1;
    for (int i = 0; i < 10_000 && session.getMostRecentRevisionNumber() < latest; i++) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
    assertEquals(latest, session.getMostRecentRevisionNumber(), "the automatic commits were published");
    while (head < latest) {
      accept(head + 1);
    }
  }

  /** Commit, and check what the commit stored and what the new revision reads. */
  HOTCommittedPages commit() {
    closeWriter();
    transaction().commit();
    final int latest = session.getMostRecentRevisionNumber();
    assertTrue(latest > head, "a commit makes a revision");
    while (head < latest) {
      accept(head + 1);
    }
    return base;
  }

  private void accept(final int revision) {
    head = revision;
    models.put(revision, copy(model));
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader reader = rtx.getStorageEngineReader();
      final HOTCommittedPages now = HOTCommittedPages.read(reader, kind.root(reader));
      final List<StoredPage> unchanged = new ArrayList<>(now.unchangedSince(base));
      unchanged.removeIf(page -> changed.contains(page.content()));
      assertEquals(List.of(), unchanged, "revision " + revision + " stored pages which no operation had changed");
      assertEquals(List.of(), now.staleChains(), "revision " + revision);
      for (final StoredPage page : now.all()) {
        final StoredPage before = base.at(page.offset());
        if (before != null) {
          assertEquals(before, page, "a page which the commit did not store keeps its content and its chain");
        }
      }
      pages.put(revision, now);
      base = now;
      changed.clear();
      verify(reader, revision);
    }
  }

  void rollback() {
    closeWriter();
    transaction().rollback();
    returnTo(head);
  }

  void revertTo(final int revision) {
    closeWriter();
    transaction().revertTo(revision);
    returnTo(revision);
  }

  void truncateTo(final int revision) {
    closeWriter();
    transaction().truncateTo(revision);
    closeTransaction();
    models.keySet().removeIf(other -> other > revision);
    pages.keySet().removeIf(other -> other > revision);
    head = revision;
    returnTo(revision);
  }

  private void returnTo(final int revision) {
    model = copy(models.get(revision));
    base = pages.get(revision);
    changed.clear();
  }

  /** Close the store without a commit and open it again with cold caches. */
  void reopen() {
    close();
    open();
  }

  private void open() {
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(databasePath);
    session = database.beginResourceSession(RESOURCE);
    assertEquals(head, session.getMostRecentRevisionNumber());
    returnTo(head);
  }

  int head() {
    return head;
  }

  HOTCommittedPages pages() {
    return base;
  }

  /** Every revision reads as its model and names exactly the pages it named when it was committed. */
  void verifyAllRevisions() {
    for (int revision = 1; revision <= head; revision++) {
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
        final StorageEngineReader reader = rtx.getStorageEngineReader();
        assertEquals(List.copyOf(pages.get(revision).all()),
            List.copyOf(HOTCommittedPages.read(reader, kind.root(reader)).all()), "pages of revision " + revision);
        verify(reader, revision);
      }
    }
  }

  private void verify(final StorageEngineReader reader, final int revision) {
    final TreeMap<Long, TreeSet<Integer>> expected = models.get(revision);
    final PageReference root = kind.root(reader);
    if (root == null || root.getKey() < 0) {
      assertTrue(expected.isEmpty(), "revision " + revision + " has no index");
      return;
    }
    for (final long id : ids) {
      assertEquals(HOTIndexKind.readable(expected.get(id)), kind.read(reader, id),
          () -> "id " + id + " in revision " + revision);
    }
    final HOTInvariantValidator.Result structure = HOTInvariantValidator.validate(root, reader);
    assertTrue(structure.isOk(), () -> "revision " + revision + ": " + structure.violations());
  }

  JsonNodeTrx transaction() {
    if (wtx == null) {
      wtx = autoCommitNodes > 0
          ? session.beginNodeTrx(autoCommitNodes, afterCommit)
          : session.beginNodeTrx();
    }
    return wtx;
  }

  private HOTIndexKind.Writer writer() {
    if (writer == null) {
      final StorageEngineWriter open = transaction().getStorageEngineWriter();
      engine = open;
      storedNodes = new HOTStoredNodeObserver(open);
      adversary = evicting
          ? new HOTLeafEvictionAdversary(storedNodes.engine())
          : null;
      final StorageEngineWriter observed = evicting
          ? adversary.engine()
          : storedNodes.engine();
      writer = smallPostingPages
          ? kind.openWithSmallPostingPages(observed)
          : kind.open(observed);
    }
    return writer;
  }

  private void closeWriter() {
    if (writer != null) {
      writer.close();
      writer = null;
      adversary = null;
      storedNodes.verifyUntouched();
      verifyNoLeafIsHeld();
    }
  }

  /** No operation holds a leaf of the page cache beyond its end. */
  void verifyNoLeafIsHeld() {
    final StorageEngineWriter open = transaction().getStorageEngineWriter();
    for (final HOTLeafPage leaf : open.getBufferManager().getHOTLeafPageCache().asMap().values()) {
      assertEquals(0, leaf.getGuardCount(), () -> "leaf " + leaf.getPageKey() + " is still held");
    }
  }

  private void closeTransaction() {
    closeWriter();
    if (wtx != null) {
      wtx.close();
      wtx = null;
    }
  }

  private static TreeMap<Long, TreeSet<Integer>> copy(final TreeMap<Long, TreeSet<Integer>> source) {
    final TreeMap<Long, TreeSet<Integer>> copy = new TreeMap<>();
    source.forEach((id, payloads) -> copy.put(id, new TreeSet<>(payloads)));
    return copy;
  }

  @Override
  public void close() {
    if (wtx != null && !wtx.isClosed()) {
      closeWriter();
      wtx.rollback();
      wtx.close();
    }
    writer = null;
    wtx = null;
    if (database != null) {
      session.close();
      database.close();
      database = null;
    }
  }
}
