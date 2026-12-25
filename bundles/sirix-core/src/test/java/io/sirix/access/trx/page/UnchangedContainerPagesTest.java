/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.brackit.query.atomic.Int32;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.page.CASPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.delegates.BitmapReferencesPage;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-312: a commit writes no page whose image is byte-identical to the image of the same page in
 * the revision the transaction is derived from.
 *
 * <p>
 * The oracle is the data file itself. The test walks its page frames (FMT-202), assigns each frame
 * to the commit whose revision root follows it (the revision root is the last page a commit writes,
 * TXN-304), and counts frames and bytes per commit and per page kind. Content is checked against a
 * model the test keeps on its own, for every revision, warm and after reopen, revert and truncate.
 */
@Verifies("TXN-312")
final class UnchangedContainerPagesTest {

  private static final String RESOURCE = "resource";

  private static final int OBJECTS = 48;

  /** The page kinds a revision root references directly and that hold no revision of their own. */
  private static final Set<PageKind> CONTAINERS = EnumSet.of(PageKind.NAMEPAGE, PageKind.PATHSUMMARYPAGE,
      PageKind.CASPAGE, PageKind.PATHPAGE, PageKind.DEWEYIDPAGE);

  enum Index {
    NONE, CAS, PATH, NAME
  }

  enum Transactions {
    ONE_FOR_THE_SERIES, ONE_PER_COMMIT
  }

  /** One small commit of the series. */
  enum Step {
    /** Change one number that the CAS index covers. */
    NUMBER,
    /** Change one string of a field that the CAS and the path index of this test do not cover. */
    STRING,
    /** Commit without a change. */
    EMPTY,
    /** Append an object whose field name is new: the name and path-summary containers change. */
    NEW_FIELD,
    /** Append an object with known field names. */
    APPEND
  }

  private static final Step[] SERIES = {Step.NUMBER, Step.STRING, Step.EMPTY, Step.STRING, Step.NEW_FIELD, Step.STRING,
      Step.NUMBER, Step.APPEND, Step.EMPTY, Step.STRING, Step.NUMBER};

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> configurations() {
    final List<Arguments> configurations = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final Transactions transactions : Transactions.values()) {
        for (final Index index : Index.values()) {
          configurations.add(Arguments.of(versioning, true, false, index, transactions));
        }
        // A CAS and a path index need the path summary; without it the name index is the one left.
        configurations.add(Arguments.of(versioning, false, false, Index.NONE, transactions));
        configurations.add(Arguments.of(versioning, false, false, Index.NAME, transactions));
        configurations.add(Arguments.of(versioning, true, true, Index.NONE, transactions));
        configurations.add(Arguments.of(versioning, true, true, Index.CAS, transactions));
      }
    }
    return configurations.stream();
  }

  @ParameterizedTest(name = "{0}, path summary {1}, DeweyIDs {2}, index {3}, {4}")
  @MethodSource("configurations")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aCommitWritesNoFrameThatAlreadyExists(final VersioningType versioning, final boolean pathSummary,
      final boolean deweyIds, final Index index, final Transactions transactions) throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    final Model model = new Model();
    final List<Step> steps = new ArrayList<>();
    createDatabase(databasePath, versioning, pathSummary, deweyIds, StorageType.FILE_CHANNEL);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      runSeries(session, model, index, transactions, steps);
      assertEveryRevisionMatches(session, model, index);
    }

    final List<Commit> commits = commitsOf(databasePath);
    // Revision 0 is the bootstrap, revision 1 the load; the series starts at revision 2.
    assertEquals(steps.size() + 2, commits.size(), "one group of frames per committed revision");
    assertNoFrameIsWrittenTwice(commits);

    for (int i = 0; i < steps.size(); i++) {
      final Step step = steps.get(i);
      final Commit commit = commits.get(i + 2);
      final String what = step + " commit of revision " + (i + 2) + " wrote " + commit.describe();
      switch (step) {
        case EMPTY -> {
          assertEquals(1, commit.frames.size(), what);
          assertEquals(PageKind.REVISIONROOTPAGE, commit.frames.getFirst().kind, what);
          assertEquals(commit.frames.getFirst().grossBytes, commit.grossBytes(), what);
        }
        case STRING -> {
          // Neither a name nor a path changes, and the CAS and the path index cover another field.
          // The name index covers every field: it rewrites one of its pages, so its container changes.
          final Set<PageKind> untouched = EnumSet.copyOf(CONTAINERS);
          if (index == Index.NAME) {
            untouched.remove(PageKind.NAMEPAGE);
          }
          assertEquals(0, commit.count(untouched), what);
          assertEquals(0L, commit.bytes(untouched), what);
        }
        case NUMBER -> {
          // The number is what the index definition covers: the container of that index, and only
          // that one, may change. The CAS index does change, because its key is the number.
          final Set<PageKind> untouched = EnumSet.copyOf(CONTAINERS);
          final PageKind indexContainer = containerOf(index);
          if (indexContainer != null) {
            untouched.remove(indexContainer);
          }
          assertEquals(0, commit.count(untouched), what);
          assertEquals(index == Index.CAS
              ? 1
              : 0, commit.count(EnumSet.of(PageKind.CASPAGE)), what);
        }
        case NEW_FIELD, APPEND -> {
          // The change is real: a name gains a use and the path summary a reference, and both must
          // reach the file (no update lost to the rule).
          assertEquals(1, commit.count(EnumSet.of(PageKind.NAMEPAGE)), what);
          assertEquals(pathSummary
              ? 1
              : 0, commit.count(EnumSet.of(PageKind.PATHSUMMARYPAGE)), what);
        }
        default -> throw new AssertionError(step);
      }
    }

    // Cold: every revision still reads the same from the file alone.
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEveryRevisionMatches(session, model, index);
      assertAKeptPageKeepsItsChecksum(session, steps);
    }
  }

  /**
   * A revision root that references the page of its predecessor must name it by the same key and the
   * same checksum, so the kept page stays verified on read.
   */
  private static void assertAKeptPageKeepsItsChecksum(final JsonResourceSession session, final List<Step> steps) {
    int keptContainers = 0;
    for (int revision = 2; revision <= session.getMostRecentRevisionNumber(); revision++) {
      try (JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(revision - 1);
          JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(revision)) {
        final RevisionRootPage rootBefore = before.getStorageEngineReader().getActualRevisionRootPage();
        final RevisionRootPage rootAfter = after.getStorageEngineReader().getActualRevisionRootPage();
        for (int offset = 0; offset < RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT; offset++) {
          final PageReference stored = rootBefore.referenceAtOffset(offset);
          final PageReference kept = rootAfter.referenceAtOffset(offset);
          final String slot = "slot " + offset + " of revision " + revision;
          if (steps.get(revision - 2) == Step.EMPTY) {
            // Nothing below the revision root was written: every slot names what it named before.
            assertEquals(stored == null, kept == null, slot);
            if (stored != null) {
              assertEquals(stored.getKey(), kept.getKey(), slot);
            }
          }
          // A slot whose page was never stored names no key and has no checksum.
          if (stored != null && kept != null && stored.getKey() != Constants.NULL_ID_LONG
              && stored.getKey() == kept.getKey()) {
            assertTrue(stored.hasHash(), slot);
            assertTrue(kept.hasHash(), slot);
            assertEquals(stored.getHashAsLong(), kept.getHashAsLong(), slot);
            keptContainers++;
          }
        }
      }
    }
    assertTrue(keptContainers > 0, "the series keeps at least one page");
  }

  static Stream<Arguments> versioningAndStorage() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      arguments.add(Arguments.of(versioning, StorageType.FILE_CHANNEL));
      arguments.add(Arguments.of(versioning, StorageType.MEMORY_MAPPED));
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndStorage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void everyRevisionReadsTheSameAfterReopenRevertAndTruncate(final VersioningType versioning, final StorageType storage)
      throws IOException {
    // Windows cannot truncate a file in place while it is memory-mapped (docs/KNOWN_LIMITATIONS.md,
    // issue 1620). There the reopen and revert phases still run, and the case is reported as skipped
    // at its end.
    final boolean truncatesInPlace = !(OS.WINDOWS.isCurrentOs() && storage == StorageType.MEMORY_MAPPED);
    for (final Index index : Index.values()) {
      final Path databasePath = temporaryDirectory.resolve("database-" + index);
      final Model model = new Model();
      final List<Step> steps = new ArrayList<>();
      createDatabase(databasePath, versioning, true, false, storage);

      final int revertTarget;
      final int headAfterRevert;
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        runSeries(session, model, index, Transactions.ONE_PER_COMMIT, steps);

        // Revert to the revision before the new field name, then commit: the head equals that revision.
        revertTarget = 2 + List.of(SERIES).indexOf(Step.NEW_FIELD) - 1;
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.revertTo(revertTarget);
          wtx.commit();
        }
        model.revertTo(revertTarget);
        headAfterRevert = session.getMostRecentRevisionNumber();
        assertEquals(model.lastRevision(), headAfterRevert);

        // The reverted line goes on: a change that the revision reverted to does not hold.
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          apply(wtx, model, Step.STRING, model.lastRevision() + 1);
          wtx.commit();
          model.commit();
          apply(wtx, model, Step.NEW_FIELD, model.lastRevision() + 1);
          wtx.commit();
          model.commit();
        }
        assertEveryRevisionMatches(session, model, index);
      }

      final List<Commit> commits = commitsOf(databasePath);
      assertNoFrameIsWrittenTwice(commits);
      final Commit revert = commits.get(headAfterRevert);
      assertEquals(1, revert.frames.size(),
          "a revert that changes nothing below the revision root writes the root alone: " + revert.describe());

      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEveryRevisionMatches(session, model, index);

        if (truncatesInPlace) {
          // Truncate to the revert: the revisions it shares its containers with must stay readable.
          try (JsonNodeTrx wtx = session.beginNodeTrx()) {
            wtx.truncateTo(headAfterRevert);
          }
          model.truncateTo(headAfterRevert);
          assertEquals(headAfterRevert, session.getMostRecentRevisionNumber());
          assertEveryRevisionMatches(session, model, index);
        }

        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          apply(wtx, model, Step.NUMBER, model.lastRevision() + 1);
          wtx.commit();
          model.commit();
        }
        assertEveryRevisionMatches(session, model, index);
      }

      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEveryRevisionMatches(session, model, index);
      }
      assertNoFrameIsWrittenTwice(commitsOf(databasePath));
    }
    assumeTrue(truncatesInPlace,
        "MEMORY_MAPPED in-place truncation fails on Windows (issue 1620); reopen and revert were checked");
  }

  /**
   * Every kind of container that is copied on first access, opened through the writer and not
   * changed. The first commit stores the containers this resource never had; from then on a commit
   * has nothing to store below its revision root.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void openingEveryKindOfContainerWithoutAChangeStoresNothing(final VersioningType versioning) throws IOException {
    final Set<IndexType> containers = EnumSet.of(IndexType.PATH, IndexType.CAS, IndexType.NAME, IndexType.PROJECTION,
        IndexType.VALIDTIME, IndexType.TEMPORAL_AGGREGATE, IndexType.CHANGE_LOG);
    final Path databasePath = temporaryDirectory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .useDeweyIDs(true)
                                                   .validTimeConfig(new ValidTimeConfig("/[]/from", "/[]/to"))
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .build());
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
          [{"name":"a","from":"2024-01-01T00:00:00Z","to":"2025-01-01T00:00:00Z"},
           {"name":"b","from":"2023-01-01T00:00:00Z","to":"2026-01-01T00:00:00Z"}]"""), JsonNodeTrx.Commit.NO);
      final var name = new PathParser("/[]/name", PathParser.Type.JSON).parse();
      final var from = new PathParser("/[]/from", PathParser.Type.JSON).parse();
      final var to = new PathParser("/[]/to", PathParser.Type.JSON).parse();
      session.getWtxIndexController(wtx.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(name), 0, IndexDef.DbType.JSON),
                 IndexDefs.createPathIdxDef(Set.of(name), 0, IndexDef.DbType.JSON),
                 IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
                 IndexDefs.createProjectionIdxDef(new PathParser("/[]", PathParser.Type.JSON).parse(), List.of(name),
                     List.of(Type.STR), 0, IndexDef.DbType.JSON),
                 IndexDefs.createValidTimeIdxDef(Set.of(from, to), 0, IndexDef.DbType.JSON)), wtx);
      wtx.commit();
      for (int commit = 0; commit < 4; commit++) {
        for (final IndexType container : containers) {
          wtx.getStorageEngineWriter().prepareSecondaryIndexPage(container);
        }
        wtx.commit();
      }
    }

    final List<Commit> commits = commitsOf(databasePath);
    assertEquals(6, commits.size());
    for (int revision = 3; revision <= 5; revision++) {
      final Commit commit = commits.get(revision);
      assertEquals(1, commit.frames.size(), "revision " + revision + " wrote " + commit.describe());
      assertEquals(PageKind.REVISIONROOTPAGE, commit.frames.getFirst().kind);
    }
  }

  @Test
  void aContainerNeedsAComparisonOnlyWhenNoPageBelowItIsInTheCommit() {
    final CASPage withoutPages = new CASPage();
    assertFalse(UnchangedContainerPages.hasChildInCommit(withoutPages));

    final CASPage withStoredPage = new CASPage();
    withStoredPage.getOrCreateReference(0).setKey(4096);
    assertFalse(UnchangedContainerPages.hasChildInCommit(withStoredPage));

    final CASPage withLoggedPage = new CASPage();
    withLoggedPage.getOrCreateReference(0).setKey(4096);
    withLoggedPage.getOrCreateReference(1).setLogKey(7);
    assertTrue(UnchangedContainerPages.hasChildInCommit(withLoggedPage));

    final CASPage withSpilledPage = new CASPage();
    withSpilledPage.getOrCreateReference(0).setKey(IOStorage.spillKey(1, 64));
    assertTrue(UnchangedContainerPages.hasChildInCommit(withSpilledPage));
  }

  /**
   * From 1,009 indexes on a container keeps one slot per possible index, and the slots without an
   * index hold no reference. Such a container is kept and written like every other one.
   */
  @Test
  void aContainerWithEmptySlotsIsKeptOrWrittenLikeEveryOther() throws IOException {
    final int indexes = BitmapReferencesPage.THRESHOLD + 1;
    final Path databasePath = temporaryDirectory.resolve("database");
    createDatabase(databasePath, VersioningType.SLIDING_SNAPSHOT, false, false, StorageType.FILE_CHANNEL);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final long storedPage;
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO);
        wtx.commit();
        final StorageEngineReader reader = wtx.getStorageEngineReader();
        storedPage = reader.getActualRevisionRootPage().getIndirectDocumentIndexPageReference().getKey();
        // The index trees do not matter here: every slot names a page that is stored already.
        final CASPage container = wtx.getStorageEngineWriter().prepareSecondaryIndexPage(IndexType.CAS);
        for (int index = 0; index < indexes; index++) {
          container.getIndirectPageReference(index).setKey(storedPage);
        }
        assertTrue(container.getReferences().contains(null), "no slot is empty");
        wtx.commit();
      }
      final long containerKey = casContainerKey(session, 2);
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.getStorageEngineWriter().prepareSecondaryIndexPage(IndexType.CAS);
        wtx.commit();
        assertEquals(containerKey, casContainerKey(session, 3), "the container did not change");
        final CASPage container = wtx.getStorageEngineWriter().prepareSecondaryIndexPage(IndexType.CAS);
        container.getIndirectPageReference(indexes).setKey(storedPage);
        wtx.commit();
        assertNotEquals(containerKey, casContainerKey(session, 4), "the container got one more index");
      }
      try (StorageEngineReader reader = session.beginStorageEngineReader(4)) {
        final CASPage container = reader.getCASPage(reader.getActualRevisionRootPage());
        assertEquals(storedPage, container.getIndirectPageReference(indexes).getKey());
      }
    }
  }

  private static long casContainerKey(final JsonResourceSession session, final int revision) {
    try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      return reader.getActualRevisionRootPage().getCASPageReference().getKey();
    }
  }

  @Test
  void thePredecessorIsTheStoredPageInTheSameSlotOfTheRevisionTheTransactionIsDerivedFrom() {
    final RevisionRootPage represented = new RevisionRootPage();
    represented.getCASPageReference().setKey(4096);
    final RevisionRootPage next = new RevisionRootPage(represented, 2);

    assertSame(represented.getCASPageReference(),
        UnchangedContainerPages.predecessorOf(represented, next, next.getCASPageReference()));
    // The represented revision never stored a path container.
    assertNull(UnchangedContainerPages.predecessorOf(represented, next, next.getPathPageReference()));
    // The represented revision has no such slot at all.
    assertNull(represented.referenceAtOffset(next.offsetOfReference(next.getChangeLogIndexPageReference())));
    assertNull(UnchangedContainerPages.predecessorOf(represented, next, next.getChangeLogIndexPageReference()));
    // The bootstrap revision is derived from itself.
    assertNull(UnchangedContainerPages.predecessorOf(represented, represented, represented.getCASPageReference()));
    // A reference that names the same page but is not the slot of the new root.
    final PageReference sameKey = new PageReference().setKey(4096);
    assertEquals(RevisionRootPage.NO_SLOT, next.offsetOfReference(sameKey));
    assertNull(UnchangedContainerPages.predecessorOf(represented, next, sameKey));
    // A revision root has no slot outside its reference count.
    assertThrows(IndexOutOfBoundsException.class, () -> next.referenceAtOffset(-1));
    assertThrows(IndexOutOfBoundsException.class,
        () -> next.referenceAtOffset(RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT));
  }

  @Test
  void aKeptPageIsNamedByTheKeyAndTheChecksumOfItsPredecessor() {
    final RevisionRootPage represented = new RevisionRootPage();
    represented.getPathSummaryPageReference().setKey(4096).setHash(42L);
    // A predecessor without a checksum must not leave another page's checksum behind.
    represented.getCASPageReference().setKey(8192);
    final RevisionRootPage next = new RevisionRootPage(represented, 2);
    final UnchangedContainerPages pages = new UnchangedContainerPages(configuration(), represented, next);
    final PageReference summary = next.getPathSummaryPageReference();
    final PageReference cas = next.getCASPageReference();
    pages.keepStoredImage(summary, new PathSummaryPage());
    pages.keepStoredPage(cas, new CASPage());

    // A logged reference: no key, and in the first case no checksum either.
    log(summary, 3);
    log(cas, 4);
    cas.setHash(7L);

    assertTrue(pages.keepsPredecessor(summary, new PathSummaryPage()));
    assertEquals(4096, summary.getKey());
    assertTrue(summary.hasHash());
    assertEquals(42L, summary.getHashAsLong());

    assertTrue(pages.keepsPredecessor(cas, new CASPage()));
    assertEquals(8192, cas.getKey());
    assertFalse(cas.hasHash());
  }

  /** Whether the stored container was handed over as a page or as its image: the images decide. */
  @ParameterizedTest(name = "changed in place: {0}")
  @ValueSource(booleans = {true, false})
  void theImagesDecide(final boolean changedInPlace) {
    final RevisionRootPage represented = new RevisionRootPage();
    represented.getPathSummaryPageReference().setKey(4096);
    final RevisionRootPage next = new RevisionRootPage(represented, 2);
    final PageReference reference = next.getPathSummaryPageReference();
    final UnchangedContainerPages pages = new UnchangedContainerPages(configuration(), represented, next);
    final PathSummaryPage stored = new PathSummaryPage();
    stored.getOrCreateReference(0).setKey(512);
    if (changedInPlace) {
      pages.keepStoredImage(reference, stored);
    } else {
      pages.keepStoredPage(reference, stored);
    }
    log(reference, 3);

    // A page below the container has another key: the image differs in content, not in length.
    final PathSummaryPage changed = changedInPlace
        ? stored
        : new PathSummaryPage();
    changed.getOrCreateReference(0).setKey(1024);
    assertFalse(pages.keepsPredecessor(reference, changed));
    // An image of another length, shorter and longer.
    assertFalse(pages.keepsPredecessor(reference, new PathSummaryPage()));
    final PathSummaryPage longer = new PathSummaryPage();
    longer.getOrCreateReference(0).setKey(512);
    longer.getOrCreateReference(1).setKey(1024);
    assertFalse(pages.keepsPredecessor(reference, longer));
    assertEquals(Constants.NULL_ID_LONG, reference.getKey(), "a container that is written gets its key by the write");

    // The scratch is reused: an earlier comparison leaves nothing behind.
    final PathSummaryPage same = new PathSummaryPage();
    same.getOrCreateReference(0).setKey(512);
    assertTrue(pages.keepsPredecessor(reference, same));
    assertEquals(4096, reference.getKey());
  }

  @Test
  void aContainerWhoseStoredPageIsNotKnownIsWritten() {
    final RevisionRootPage represented = new RevisionRootPage();
    represented.getPathSummaryPageReference().setKey(4096);
    final RevisionRootPage next = new RevisionRootPage(represented, 2);
    final UnchangedContainerPages pages = new UnchangedContainerPages(configuration(), represented, next);

    // Nobody handed it over.
    assertFalse(pages.keepsPredecessor(next.getPathSummaryPageReference(), new PathSummaryPage()));
    // The represented revision stores no path container.
    final PageReference path = next.getPathPageReference();
    pages.keepStoredPage(path, new PathPage());
    assertFalse(pages.keepsPredecessor(path, new PathPage()));
    // The transaction flushed the container itself: the page under that key is not the predecessor.
    final PageReference summary = next.getPathSummaryPageReference();
    summary.setKey(65_536);
    pages.keepStoredPage(summary, new PathSummaryPage());
    pages.keepStoredImage(summary, new PathSummaryPage());
    assertFalse(pages.keepsPredecessor(summary, new PathSummaryPage()));
    assertEquals(65_536, summary.getKey());
    // The bootstrap revision is derived from itself.
    final UnchangedContainerPages bootstrap = new UnchangedContainerPages(configuration(), represented, represented);
    bootstrap.keepStoredPage(represented.getPathSummaryPageReference(), new PathSummaryPage());
    assertFalse(bootstrap.keepsPredecessor(represented.getPathSummaryPageReference(), new PathSummaryPage()));
  }

  private static ResourceConfiguration configuration() {
    return ResourceConfiguration.newBuilder(RESOURCE).build();
  }

  /** What the transaction intent log does to the reference of a page it takes. */
  private static void log(final PageReference reference, final int logKey) {
    reference.setKey(Constants.NULL_ID_LONG);
    reference.setLogKey(logKey);
  }

  private static void createDatabase(final Path databasePath, final VersioningType versioning,
      final boolean pathSummary, final boolean deweyIds, final StorageType storage) {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      // An empty pipeline keeps the stored image equal to the page image, so a frame names its kind.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .buildPathSummary(pathSummary)
                                                   .useDeweyIDs(deweyIds)
                                                   .storageType(storage)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .build());
    }
  }

  private static void runSeries(final JsonResourceSession session, final Model model, final Index index,
      final Transactions transactions, final List<Step> steps) {
    JsonNodeTrx wtx = session.beginNodeTrx();
    try {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(model.load()), JsonNodeTrx.Commit.NO);
      final IndexDef definition = definitionOf(index);
      if (definition != null) {
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(definition), wtx);
      }
      wtx.commit();
      model.commit();

      for (final Step step : SERIES) {
        if (transactions == Transactions.ONE_PER_COMMIT) {
          wtx.close();
          wtx = session.beginNodeTrx();
        }
        apply(wtx, model, step, model.lastRevision() + 1);
        wtx.commit();
        model.commit();
        steps.add(step);
      }
    } catch (final RuntimeException | Error failure) {
      // Close refuses a transaction with pending changes; do not let that hide the failure.
      try {
        wtx.rollback();
      } catch (final RuntimeException rollbackFailure) {
        failure.addSuppressed(rollbackFailure);
      }
      throw failure;
    } finally {
      wtx.close();
    }
  }

  private static @Nullable IndexDef definitionOf(final Index index) {
    final var path = new PathParser("/[]/p", PathParser.Type.JSON).parse();
    return switch (index) {
      case NONE -> null;
      case CAS -> IndexDefs.createCASIdxDef(false, Type.INT, Set.of(path), 0, IndexDef.DbType.JSON);
      case PATH -> IndexDefs.createPathIdxDef(Set.of(path), 0, IndexDef.DbType.JSON);
      case NAME -> IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    };
  }

  private static @Nullable PageKind containerOf(final Index index) {
    return switch (index) {
      case NONE -> null;
      case CAS -> PageKind.CASPAGE;
      case PATH -> PageKind.PATHPAGE;
      case NAME -> PageKind.NAMEPAGE;
    };
  }

  /** Apply one step to the transaction and to the model; {@code revision} only varies the values. */
  private static void apply(final JsonNodeTrx wtx, final Model model, final Step step, final int revision) {
    final int target = (revision * 7) % OBJECTS;
    switch (step) {
      case NUMBER -> {
        moveToValue(wtx, target, "p");
        wtx.setNumberValue(100_000 + revision);
        model.set(target, "p", 100_000 + revision);
      }
      case STRING -> {
        moveToValue(wtx, target, "q");
        wtx.setStringValue("changed in " + revision);
        model.set(target, "q", "changed in " + revision);
      }
      case EMPTY -> {
      }
      case NEW_FIELD -> {
        final String field = "field" + revision;
        moveToArray(wtx);
        wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"" + field + "\":" + revision + "}"),
            JsonNodeTrx.Commit.NO);
        model.append(field, revision);
      }
      case APPEND -> {
        moveToArray(wtx);
        wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"p\":" + revision + "}"),
            JsonNodeTrx.Commit.NO);
        model.append("p", revision);
      }
      default -> throw new AssertionError(step);
    }
  }

  private static void moveToArray(final JsonNodeTrx wtx) {
    wtx.moveToDocumentRoot();
    assertTrue(wtx.moveToFirstChild());
  }

  /** Move to the value of {@code field} in the object at {@code position} of the top-level array. */
  private static void moveToValue(final JsonNodeTrx wtx, final int position, final String field) {
    moveToArray(wtx);
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < position; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
    assertTrue(wtx.moveToFirstChild());
    while (!field.equals(wtx.getName().getLocalName())) {
      assertTrue(wtx.moveToRightSibling());
    }
    if (!wtx.isNumberValue() && !wtx.isStringValue()) {
      assertTrue(wtx.moveToFirstChild());
    }
  }

  private static void assertEveryRevisionMatches(final JsonResourceSession session, final Model model,
      final Index index) {
    assertEquals(model.lastRevision(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= model.lastRevision(); revision++) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).build().call();
      assertEquals(model.json(revision), out.toString(), "content of revision " + revision);

      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
        final IndexController<?, ?> controller = session.getRtxIndexController(revision);
        final IndexDef definition = controller.getIndexes().getIndexDefs().isEmpty()
            ? null
            : controller.getIndexes().getIndexDefs().iterator().next();
        assertEquals(index != Index.NONE, definition != null, "index catalogue of revision " + revision);
        switch (index) {
          case CAS -> {
            for (final int value : model.numbers(revision)) {
              assertEquals(model.count(revision, value),
                  nodeKeys(controller
                                     .openCASIndex(rtx.getStorageEngineReader(), definition,
                                         controller.createCASFilter(Set.of("/[]/p"), new Int32(value), SearchMode.EQUAL,
                                             new JsonPCRCollector(rtx)))),
                  "CAS index of revision " + revision + " for " + value);
            }
          }
          case NAME ->
            assertEquals(model.fields(revision, "p"), nodeKeys(controller.openNameIndex(rtx.getStorageEngineReader(),
                definition, controller.createNameFilter(Set.of("p")))), "name index of revision " + revision);
          case PATH, NONE -> {
            // The path index is read through the path summary by the query layer; content is the oracle here.
          }
          default -> throw new AssertionError(index);
        }
      }
    }
  }

  private static long nodeKeys(final Iterator<NodeReferences> references) {
    long count = 0;
    while (references.hasNext()) {
      count += references.next().getNodeKeys().getLongCardinality();
    }
    return count;
  }

  private static void assertNoFrameIsWrittenTwice(final List<Commit> commits) {
    final Map<ByteBuffer, Integer> firstWrittenBy = new HashMap<>();
    for (int revision = 0; revision < commits.size(); revision++) {
      for (final Frame frame : commits.get(revision).frames) {
        final Integer earlier = firstWrittenBy.putIfAbsent(ByteBuffer.wrap(frame.image), revision);
        assertFalse(earlier != null, "revision " + revision + " wrote a " + frame.kind + " page of " + frame.grossBytes
            + " bytes whose image revision " + earlier + " had already written");
      }
    }
  }

  /** The page frames of the resource's data file, grouped by the commit that wrote them. */
  private List<Commit> commitsOf(final Path databasePath) throws IOException {
    final byte[] file =
        Files.readAllBytes(databasePath.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data"));
    final ByteBuffer buffer = ByteBuffer.wrap(file).order(ByteOrder.nativeOrder());
    final List<Commit> commits = new ArrayList<>();
    Commit open = new Commit();
    long position = IOStorage.DATA_REGION_START;
    while (position + Integer.BYTES <= file.length) {
      final int length = buffer.getInt((int) position);
      if (length <= 0 || position + Integer.BYTES + length > file.length) {
        // Alignment padding or the preallocated tail.
        position += 8;
        continue;
      }
      final byte[] image =
          Arrays.copyOfRange(file, (int) position + Integer.BYTES, (int) position + Integer.BYTES + length);
      final long next = (position + Integer.BYTES + length + 7) & ~7L;
      final Frame frame = new Frame(PageKind.getKind(image[0]), image, (int) (next - position));
      open.frames.add(frame);
      if (frame.kind == PageKind.REVISIONROOTPAGE) {
        commits.add(open);
        open = new Commit();
      }
      position = next;
    }
    assertTrue(open.frames.isEmpty(), "frames behind the last revision root: " + open.describe());
    return commits;
  }

  private record Frame(PageKind kind, byte[] image, int grossBytes) {
  }

  private static final class Commit {
    private final List<Frame> frames = new ArrayList<>();

    int count(final Set<PageKind> kinds) {
      int count = 0;
      for (final Frame frame : frames) {
        if (kinds.contains(frame.kind)) {
          count++;
        }
      }
      return count;
    }

    long bytes(final Set<PageKind> kinds) {
      long bytes = 0;
      for (final Frame frame : frames) {
        if (kinds.contains(frame.kind)) {
          bytes += frame.grossBytes;
        }
      }
      return bytes;
    }

    long grossBytes() {
      long bytes = 0;
      for (final Frame frame : frames) {
        bytes += frame.grossBytes;
      }
      return bytes;
    }

    String describe() {
      final StringBuilder description = new StringBuilder();
      for (final Frame frame : frames) {
        description.append(frame.kind).append('(').append(frame.grossBytes).append(") ");
      }
      return description.toString().trim();
    }
  }

  /** The document the test expects, per revision, kept without reading the store. */
  private static final class Model {
    private final List<Map<String, Object>> current = new ArrayList<>();

    private final List<List<Map<String, Object>>> revisions = new ArrayList<>();

    Model() {
      // Revision 0 is the empty bootstrap revision.
      revisions.add(List.of());
    }

    String load() {
      for (int i = 0; i < OBJECTS; i++) {
        final Map<String, Object> object = new LinkedHashMap<>();
        object.put("p", i);
        object.put("q", "s" + i);
        current.add(object);
      }
      return render(current);
    }

    void set(final int position, final String field, final Object value) {
      current.get(position).put(field, value);
    }

    void append(final String field, final int value) {
      final Map<String, Object> object = new LinkedHashMap<>();
      object.put(field, value);
      current.add(object);
    }

    void commit() {
      revisions.add(copy(current));
    }

    void revertTo(final int revision) {
      current.clear();
      current.addAll(copy(revisions.get(revision)));
      commit();
    }

    void truncateTo(final int revision) {
      while (revisions.size() > revision + 1) {
        revisions.removeLast();
      }
      current.clear();
      current.addAll(copy(revisions.get(revision)));
    }

    int lastRevision() {
      return revisions.size() - 1;
    }

    String json(final int revision) {
      return render(revisions.get(revision));
    }

    /** The distinct numbers stored under {@code p} in a revision, and one number no revision stores. */
    int[] numbers(final int revision) {
      return Stream.concat(revisions.get(revision).stream().map(object -> object.get("p")), Stream.of(-1))
                   .filter(Integer.class::isInstance)
                   .mapToInt(Integer.class::cast)
                   .distinct()
                   .toArray();
    }

    long count(final int revision, final int value) {
      return revisions.get(revision).stream().filter(object -> Integer.valueOf(value).equals(object.get("p"))).count();
    }

    long fields(final int revision, final String field) {
      return revisions.get(revision).stream().filter(object -> object.containsKey(field)).count();
    }

    private static List<Map<String, Object>> copy(final List<Map<String, Object>> objects) {
      final List<Map<String, Object>> copy = new ArrayList<>(objects.size());
      for (final Map<String, Object> object : objects) {
        copy.add(new LinkedHashMap<>(object));
      }
      return copy;
    }

    private static String render(final List<Map<String, Object>> objects) {
      final StringBuilder json = new StringBuilder("[");
      for (int i = 0; i < objects.size(); i++) {
        if (i > 0) {
          json.append(',');
        }
        json.append('{');
        boolean first = true;
        for (final Map.Entry<String, Object> field : objects.get(i).entrySet()) {
          if (!first) {
            json.append(',');
          }
          first = false;
          json.append('"').append(field.getKey()).append("\":");
          if (field.getValue() instanceof String) {
            json.append('"').append(field.getValue()).append('"');
          } else {
            json.append(field.getValue());
          }
        }
        json.append('}');
      }
      return json.append(']').toString();
    }
  }
}
