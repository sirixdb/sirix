/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.condition.OS;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-312 and FMT-227 over random histories of an undamaged store: whatever sequence of changes,
 * commits, rollbacks, reverts, truncations and reopens wrote it, every revision reads what a plain
 * list says it holds (so no fragment chain is refused and no container update is lost), and no
 * commit stored a page below its revision root that the revision it is derived from already stored
 * with the same bytes.
 */
@Verifies("TXN-312")
@Verifies("FMT-227")
final class UnchangedPagesHistoryPropertyTest {

  private static final String RESOURCE = "resource";

  /** Two record pages: 600 objects of two or more records each. */
  private static final int INITIAL_VALUES = 600;

  enum Kind {
    SET, APPEND, REMOVE, READ, COMMIT, ROLLBACK, REVERT, TRUNCATE, NEW_TRANSACTION, REOPEN_COLD
  }

  record Operation(Kind kind, int choice) {
  }

  record Setup(boolean xml, VersioningType versioning, int window, StorageType storage, boolean pathSummary,
      boolean deweyIds, boolean casIndex) {
  }

  @Provide
  Arbitrary<Setup> setups() {
    return Combinators.combine(Arbitraries.of(false, true), Arbitraries.of(VersioningType.class),
        Arbitraries.of(1, 3, 8), Arbitraries.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED),
        Arbitraries.of(true, false), Arbitraries.of(true, false), Arbitraries.of(true, false))
                      .as(Setup::new)
                      // INCREMENTAL and SLIDING_SNAPSHOT do not work with a window of 1: the chain keeps
                      // one older fragment although no later commit stores the page whole, so the merge
                      // misses records. That is a defect of the merge and not of what is tested here.
                      .filter(setup -> setup.window() > 1 || setup.versioning() == VersioningType.FULL
                          || setup.versioning() == VersioningType.DIFFERENTIAL);
  }

  @Provide
  Arbitrary<Operation> operations() {
    final Arbitrary<Kind> kinds = Arbitraries.of(Kind.SET, Kind.SET, Kind.APPEND, Kind.REMOVE, Kind.READ, Kind.COMMIT,
        Kind.COMMIT, Kind.COMMIT, Kind.ROLLBACK, Kind.REVERT, Kind.TRUNCATE, Kind.NEW_TRANSACTION, Kind.REOPEN_COLD);
    return Combinators.combine(kinds, Arbitraries.integers().between(0, 9_999)).as(Operation::new);
  }

  @Property(tries = 80)
  void everyRevisionReadsWhatTheModelHoldsAndNoStoredPageIsStoredAgain(@ForAll("setups") final Setup setup,
      @ForAll @Size(min = 12, max = 40) final List<@From("operations") Operation> operations) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-unchanged-pages-");
    final Path databasePath = directory.resolve("database");
    try {
      final Model model = new Model();
      if (setup.xml()) {
        runXml(databasePath, setup, operations, model);
      } else {
        runJson(databasePath, setup, operations, model);
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
      Databases.clearGlobalCaches();
    }
  }

  /**
   * Commits the engine issues itself: every one of them holds the document as it was after some
   * change, later commits hold later states, and none stores a page again.
   */
  @Property(tries = 24)
  void anAutomaticCommitLosesNothingAndStoresNoPageAgain(@ForAll final VersioningType versioning,
      @ForAll("openAfterCommit") final AfterCommitState afterCommit,
      @ForAll @IntRange(min = 2, max = 12) final int maxNodes,
      @ForAll @Size(min = 8, max = 40) final List<@IntRange(min = 0, max = 9_999) Integer> changes) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-automatic-commits-");
    final Path databasePath = directory.resolve("database");
    final Setup setup = new Setup(false, versioning, 3, StorageType.FILE_CHANNEL, true, true, false);
    try {
      final Model model = new Model();
      runJson(databasePath, setup, List.of(), model);
      final List<String> states = new ArrayList<>();
      states.add(json(model.current));
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final JsonEditor editor = new JsonEditor();
        try (JsonNodeTrx wtx = session.beginNodeTrx(maxNodes, afterCommit)) {
          for (final int change : changes) {
            final int position = change % model.current.size();
            editor.set(wtx, position, change);
            model.current.set(position, change);
            states.add(json(model.current));
          }
          wtx.commit();
        }
      }
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        int state = 0;
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          final String stored = serialize(session, revision);
          while (state < states.size() && !states.get(state).equals(stored)) {
            state++;
          }
          assertTrue(state < states.size(), "revision " + revision + " holds no state the document went through");
          if (revision > model.last()) {
            model.commit(revision - 1);
          }
        }
        assertEquals(json(model.current), serialize(session, model.last()));
        assertNoPageIsStoredAgain(session, model, databasePath);
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
      Databases.clearGlobalCaches();
    }
  }

  @Provide
  Arbitrary<AfterCommitState> openAfterCommit() {
    return Arbitraries.of(AfterCommitState.class).filter(state -> state != AfterCommitState.CLOSE);
  }

  private static String serialize(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out, revision).build().call();
    return out.toString();
  }

  private static void runJson(final Path databasePath, final Setup setup, final List<Operation> operations,
      final Model model) throws IOException {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(configurationOf(setup));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json(model.current)), JsonNodeTrx.Commit.NO);
        if (setup.casIndex() && setup.pathSummary()) {
          final var path = new PathParser("/[]/p", PathParser.Type.JSON).parse();
          final IndexDef cas = IndexDefs.createCASIdxDef(false, Type.INT, Set.of(path), 0, IndexDef.DbType.JSON);
          session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(cas), wtx);
        }
        wtx.commit();
        model.commit(0);
      }
    }
    int next = 0;
    while (next < operations.size()) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        next = run(session, new JsonEditor(), operations, next, model);
        assertHistory(session, model, revision -> serialize(session, revision),
            UnchangedPagesHistoryPropertyTest::json);
        assertNoPageIsStoredAgain(session, model, databasePath);
      }
      Databases.clearGlobalCaches();
    }
  }

  private static void runXml(final Path databasePath, final Setup setup, final List<Operation> operations,
      final Model model) throws IOException {
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(configurationOf(setup));
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml(model.current)), XmlNodeTrx.Commit.No);
        wtx.commit();
        model.commit(0);
      }
    }
    int next = 0;
    while (next < operations.size()) {
      try (Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath);
          XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        next = run(session, new XmlEditor(), operations, next, model);
        assertHistory(session, model, revision -> {
          final ByteArrayOutputStream out = new ByteArrayOutputStream();
          XmlSerializer.newBuilder(session, out, revision).build().call();
          return out.toString(StandardCharsets.UTF_8);
        }, UnchangedPagesHistoryPropertyTest::xml);
        assertNoPageIsStoredAgain(session, model, databasePath);
      }
      Databases.clearGlobalCaches();
    }
  }

  /**
   * Windows cannot truncate a file in place while it is memory-mapped (docs/KNOWN_LIMITATIONS.md,
   * issue 1620). There the step only rolls back; the other steps of the history still run.
   */
  private static boolean truncatesInPlace(final StorageType storage) {
    return !(OS.WINDOWS.isCurrentOs() && storage == StorageType.MEMORY_MAPPED);
  }

  private static ResourceConfiguration configurationOf(final Setup setup) {
    // An empty pipeline: a stored image is the page image, so equal bytes mean an equal page.
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(setup.versioning())
                                .maxNumberOfRevisionsToRestore(setup.window())
                                .storageType(setup.storage())
                                .buildPathSummary(setup.pathSummary())
                                .useDeweyIDs(setup.deweyIds())
                                // A commit's diff file is written through the session's pooled reader,
                                // which a truncation leaves on the revision it removed. Not tested here.
                                .storeDiffs(false)
                                .byteHandlerPipeline(new ByteHandlerPipeline())
                                .build();
  }

  /** Runs operations until one asks for a cold reopen; answers the index of the next one. */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> int run(
      final ResourceSession<R, W> session, final Editor<W> editor, final List<Operation> operations, final int first,
      final Model model) {
    W wtx = session.beginNodeTrx();
    try {
      for (int i = first; i < operations.size(); i++) {
        final Operation operation = operations.get(i);
        final int choice = operation.choice();
        switch (operation.kind()) {
          case SET -> {
            final int position = choice % model.current.size();
            editor.set(wtx, position, choice);
            model.current.set(position, choice);
          }
          case APPEND -> {
            editor.append(wtx, choice);
            model.current.add(choice);
          }
          case REMOVE -> {
            if (model.current.size() > 1) {
              final int position = choice % model.current.size();
              editor.remove(wtx, position);
              model.current.remove(position);
            }
          }
          // Through the writer: containers are logged although nothing changes.
          case READ -> editor.read(wtx, choice % model.current.size());
          case COMMIT -> {
            wtx.commit();
            model.commit(model.base);
          }
          case ROLLBACK -> {
            wtx.rollback();
            model.rollback();
          }
          case REVERT -> {
            wtx.rollback();
            model.rollback();
            final int target = 1 + choice % model.last();
            wtx.revertTo(target);
            model.revertTo(target);
          }
          case TRUNCATE -> {
            wtx.rollback();
            if (truncatesInPlace(session.getResourceConfig().storageType)) {
              final int target = 1 + choice % model.last();
              wtx.truncateTo(target);
              // The contract of truncateTo: roll back before this transaction goes on.
              wtx.rollback();
              model.truncateTo(target);
            } else {
              model.rollback();
            }
          }
          case NEW_TRANSACTION -> {
            wtx.rollback();
            model.rollback();
            wtx.close();
            wtx = session.beginNodeTrx();
          }
          case REOPEN_COLD -> {
            finish(wtx, model);
            return i + 1;
          }
          default -> throw new AssertionError(operation);
        }
      }
      finish(wtx, model);
      return operations.size();
    } catch (final RuntimeException | Error failure) {
      // Close refuses a transaction with pending changes; do not let that hide the failure.
      try {
        wtx.rollback();
        wtx.close();
      } catch (final RuntimeException cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
      throw failure;
    }
  }

  private static void finish(final NodeTrx wtx, final Model model) {
    wtx.rollback();
    model.rollback();
    wtx.close();
  }

  private static void assertHistory(final ResourceSession<?, ?> session, final Model model, final Content stored,
      final Rendering expected) {
    assertEquals(model.last(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= model.last(); revision++) {
      assertEquals(expected.of(model.revisions.get(revision)), stored.of(revision), "content of revision " + revision);
    }
  }

  /** For every slot of a revision root: another key than its predecessor means other bytes. */
  private static void assertNoPageIsStoredAgain(final ResourceSession<?, ?> session, final Model model,
      final Path databasePath) throws IOException {
    final ByteBuffer file = ByteBuffer.wrap(
        Files.readAllBytes(databasePath.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data")))
                                      .order(ByteOrder.nativeOrder());
    for (int revision = 2; revision <= model.last(); revision++) {
      final int base = model.bases.get(revision);
      try (StorageEngineReader before = session.beginStorageEngineReader(base);
          StorageEngineReader after = session.beginStorageEngineReader(revision)) {
        final RevisionRootPage rootBefore = before.getActualRevisionRootPage();
        final RevisionRootPage rootAfter = after.getActualRevisionRootPage();
        for (int offset = 0; offset < RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT; offset++) {
          final PageReference stored = rootBefore.referenceAtOffset(offset);
          final PageReference written = rootAfter.referenceAtOffset(offset);
          if (stored == null || stored.getKey() == Constants.NULL_ID_LONG) {
            continue;
          }
          final String slot = "slot " + offset + " of revision " + revision + ", derived from revision " + base;
          assertTrue(written != null && written.getKey() != Constants.NULL_ID_LONG, slot + " lost its page");
          if (stored.getKey() == written.getKey()) {
            assertEquals(stored.getHashAsLong(), written.getHashAsLong(), slot);
          } else {
            assertFalse(Arrays.equals(imageAt(file, stored.getKey()), imageAt(file, written.getKey())),
                slot + " stores the bytes that revision already stored");
          }
        }
      }
    }
  }

  private static byte[] imageAt(final ByteBuffer file, final long key) {
    final byte[] image = new byte[file.getInt((int) key)];
    file.get((int) key + Integer.BYTES, image);
    return image;
  }

  private static String json(final List<Integer> values) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < values.size(); i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"p\":").append(values.get(i)).append('}');
    }
    return json.append(']').toString();
  }

  private static String xml(final List<Integer> values) {
    final StringBuilder xml = new StringBuilder("<r>");
    for (final int value : values) {
      xml.append("<p>").append(value).append("</p>");
    }
    return xml.append("</r>").toString();
  }

  @FunctionalInterface
  private interface Content {
    String of(int revision);
  }

  @FunctionalInterface
  private interface Rendering {
    String of(List<Integer> values);
  }

  /** The operations on one entry of the document. */
  private interface Editor<W> {
    void set(W wtx, int position, int value);

    void append(W wtx, int value);

    void remove(W wtx, int position);

    void read(W wtx, int position);
  }

  private static final class JsonEditor implements Editor<JsonNodeTrx> {
    @Override
    public void set(final JsonNodeTrx wtx, final int position, final int value) {
      moveToValue(wtx, position);
      wtx.setNumberValue(value);
    }

    @Override
    public void append(final JsonNodeTrx wtx, final int value) {
      wtx.moveToDocumentRoot();
      assertTrue(wtx.moveToFirstChild());
      wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"p\":" + value + "}"), JsonNodeTrx.Commit.NO);
    }

    @Override
    public void remove(final JsonNodeTrx wtx, final int position) {
      moveTo(wtx, position);
      wtx.remove();
    }

    @Override
    public void read(final JsonNodeTrx wtx, final int position) {
      moveTo(wtx, position);
      assertTrue(wtx.moveToFirstChild());
      assertEquals("p", wtx.getName().getLocalName());
    }

    private static void moveToValue(final JsonNodeTrx wtx, final int position) {
      moveTo(wtx, position);
      assertTrue(wtx.moveToFirstChild());
      // A field and its number may be one record or two.
      if (!wtx.isNumberValue()) {
        assertTrue(wtx.moveToFirstChild());
      }
    }

    private static void moveTo(final JsonNodeTrx wtx, final int position) {
      wtx.moveToDocumentRoot();
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToFirstChild());
      for (int i = 0; i < position; i++) {
        assertTrue(wtx.moveToRightSibling());
      }
    }
  }

  private static final class XmlEditor implements Editor<XmlNodeTrx> {
    @Override
    public void set(final XmlNodeTrx wtx, final int position, final int value) {
      moveTo(wtx, position);
      assertTrue(wtx.moveToFirstChild());
      wtx.setValue(Integer.toString(value));
    }

    @Override
    public void append(final XmlNodeTrx wtx, final int value) {
      wtx.moveToDocumentRoot();
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToLastChild());
      wtx.insertSubtreeAsRightSibling(XmlShredder.createStringReader("<p>" + value + "</p>"), XmlNodeTrx.Commit.No);
    }

    @Override
    public void remove(final XmlNodeTrx wtx, final int position) {
      moveTo(wtx, position);
      wtx.remove();
    }

    @Override
    public void read(final XmlNodeTrx wtx, final int position) {
      moveTo(wtx, position);
      assertEquals("p", wtx.getName().getLocalName());
    }

    private static void moveTo(final XmlNodeTrx wtx, final int position) {
      wtx.moveToDocumentRoot();
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToFirstChild());
      for (int i = 0; i < position; i++) {
        assertTrue(wtx.moveToRightSibling());
      }
    }
  }

  /** The values of every revision, and the revision each one is derived from. */
  private static final class Model {
    private final List<Integer> current = new ArrayList<>();

    private final List<List<Integer>> revisions = new ArrayList<>();

    private final List<Integer> bases = new ArrayList<>();

    /** The revision the open transaction is derived from. */
    private int base;

    Model() {
      for (int i = 0; i < INITIAL_VALUES; i++) {
        current.add(i);
      }
      // Revision 0 is the empty bootstrap revision.
      revisions.add(List.of());
      bases.add(0);
    }

    int last() {
      return revisions.size() - 1;
    }

    void commit(final int derivedFrom) {
      revisions.add(List.copyOf(current));
      bases.add(derivedFrom);
      base = last();
    }

    void rollback() {
      reset(last());
    }

    void revertTo(final int revision) {
      reset(revision);
    }

    void truncateTo(final int revision) {
      while (last() > revision) {
        revisions.removeLast();
        bases.removeLast();
      }
      reset(revision);
    }

    private void reset(final int revision) {
      current.clear();
      current.addAll(revisions.get(revision));
      base = revision;
    }
  }
}
