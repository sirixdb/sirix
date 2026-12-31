/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import com.fasterxml.jackson.core.JsonFactory;
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.XmlTestHelper;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.WaitingJsonReader;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.xml.stream.XMLInputFactory;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A session is closed by one thread while another thread changes the document: what the close waits
 * for, what the writer gets afterwards, and what is on disk then.
 */
@Verifies("TXN-506")
@Verifies("TXN-505")
@Timeout(value = 240, unit = TimeUnit.SECONDS)
public final class SessionCloseDuringLongChangeTest {

  private static final Duration LONG = Duration.ofSeconds(60);
  private static final int ASYNC_CLOSES = 40;
  private static final int RECORDS = 40_000;

  private enum Format {
    JSON, XML
  }

  /** The ways to load a document through a writer; each reads its input while it writes. */
  private enum Load {
    SUBTREE(Format.JSON, true), BULK(Format.JSON, true), PARALLEL_BULK(Format.JSON, true), XML_SUBTREE(Format.XML,
        true), JSON_SHREDDER(Format.JSON, false), JACKSON_SHREDDER(Format.JSON,
            false), JSON_LINES(Format.JSON, false), XML_SHREDDER(Format.XML, false);

    private final Format format;
    /** Whether a close waits for the whole load; else it goes between two records. */
    private final boolean whole;

    Load(final Format format, final boolean whole) {
      this.format = format;
      this.whole = whole;
    }
  }

  private Database<JsonResourceSession> json;
  private Database<XmlResourceSession> xml;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    XmlTestHelper.deleteEverything();
    Databases.clearGlobalCaches();
    json = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    xml = XmlTestHelper.getDatabase(XmlTestHelper.PATHS.PATH2.getFile());
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.closeEverything();
    XmlTestHelper.closeEverything();
    Databases.clearGlobalCaches();
    JsonTestHelper.deleteEverything();
    XmlTestHelper.deleteEverything();
  }

  /**
   * Clause 6: a load may read its input from another session, also of the document that it changes.
   * Only a writer that commits by itself refuses the close of every session of its document.
   */
  @ParameterizedTest
  @CsvSource({"JSON,0", "JSON,1000000", "XML,0", "XML,1000000"})
  void aThreadInsideAChangeClosesWhatOthersOpenedButNotItsOwnWriter(final Format format, final int maxNodes) {
    commitBase(format);
    try (Database<?> other = format == Format.JSON
        ? Databases.openJsonDatabase(PATHS.PATH1.getFile())
        : Databases.openXmlDatabase(XmlTestHelper.PATHS.PATH2.getFile());
        ResourceSession<?, ?> session = open(format);
        NodeTrx writer = maxNodes == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(maxNodes)) {
      writer.runLocked(() -> {
        change(writer);
        final ResourceSession<?, ?> source = other.beginResourceSession(JsonTestHelper.RESOURCE);
        try (NodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx()) {
          assertEquals(1, reader.getRevisionNumber());
        }
        if (maxNodes == 0) {
          source.close();
          other.close();
        } else {
          assertThrows(IllegalStateException.class, source::close);
          assertThrows(IllegalStateException.class, other::close);
        }
        assertEquals(maxNodes == 0, source.isClosed());
        assertEquals(maxNodes != 0, other.isOpen());
        assertThrows(IllegalStateException.class, writer::close);
        assertThrows(IllegalStateException.class, session::close);
        assertThrows(IllegalStateException.class, format == Format.JSON
            ? json::close
            : xml::close);
        assertFalse(writer.isClosed());
        assertFalse(session.isClosed());
      });
      writer.commit();
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  /** Clause 4: a clear exception, nothing written, the last committed revision as it was. */
  @ParameterizedTest
  @CsvSource({"JSON,0", "JSON,1000000", "XML,0", "XML,1000000"})
  void theNextChangeAfterACloseIsRefusedAndNothingOfItIsStored(final Format format, final int maxNodes) {
    commitBase(format);
    final ResourceSession<?, ?> session = open(format);
    final NodeTrx writer = maxNodes == 0
        ? session.beginNodeTrx()
        : session.beginNodeTrx(maxNodes);
    change(writer);
    CompletableFuture.runAsync(session::close).join();

    assertTrue(writer.isClosed());
    assertThrows(IllegalStateException.class, () -> change(writer));
    assertThrows(IllegalStateException.class, writer::commit);
    assertThrows(IllegalStateException.class, writer::rollback);
    final AtomicBoolean ran = new AtomicBoolean();
    assertThrows(IllegalStateException.class, () -> writer.runLocked(() -> ran.set(true)));
    assertFalse(ran.get(), "work of a closed transaction must not run");
    assertDoesNotThrow(writer::close, "a second close has nothing left to do");
    assertOnlyBaseIsStored(format);
  }

  /** Clauses 1 and 2: the memory of the writer is whole until its change has ended. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aCloseWaitsForTheChangeInProgress(final Format format) throws Exception {
    commitBase(format);
    final ResourceSession<?, ?> session = open(format);
    closeTimeout(session, LONG);
    final NodeTrx writer = session.beginNodeTrx();
    final CompletableFuture<Void> close = new CompletableFuture<>();
    writer.runLocked(() -> {
      startClose(session, close);
      awaitWaiting(writer, close);
      for (int i = 0; i < 2_000; i++) {
        change(writer);
      }
      assertFalse(close.isDone(), "the close must wait until the change has ended");
      assertFalse(writer.isClosed());
    });
    close.get(60, TimeUnit.SECONDS);
    assertTrue(writer.isClosed());
    assertThrows(IllegalStateException.class, () -> change(writer));
    assertOnlyBaseIsStored(format);
  }

  /** Clause 2: a close whose time is over changes nothing and can be repeated. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aCloseThatTimesOutLeavesTheWriterUsable(final Format format) throws Exception {
    commitBase(format);
    final ResourceSession<?, ?> session = open(format);
    closeTimeout(session, Duration.ofMillis(50));
    final NodeTrx writer = session.beginNodeTrx();
    writer.runLocked(() -> {
      change(writer);
      final CompletableFuture<Void> close = new CompletableFuture<>();
      startClose(session, close);
      final Throwable refused = close.handle((done, failure) -> failure).join();
      assertEquals(SirixThreadedException.class, refused.getClass(), () -> "the close ended with " + refused);
      change(writer);
    });
    assertFalse(writer.isClosed());
    change(writer);
    writer.commit();
    session.close();
    assertTrue(writer.isClosed());
    try (ResourceSession<?, ?> reopened = open(format); NodeReadOnlyTrx reader = reopened.beginNodeReadOnlyTrx()) {
      assertEquals(2, reader.getRevisionNumber());
      toFirstChild(reader);
      assertEquals(4, reader.getChildCount(), "the base and the three changes around the refused close");
    }
  }

  /** Clause 3: a writer that is idle holds nothing, whatever it has left uncommitted. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aCloseDoesNotWaitForAnIdleWriter(final Format format) throws Exception {
    commitBase(format);
    final ResourceSession<?, ?> session = open(format);
    closeTimeout(session, Duration.ofSeconds(2));
    final CountDownLatch idle = new CountDownLatch(1);
    final CountDownLatch end = new CountDownLatch(1);
    final AtomicReference<Throwable> next = new AtomicReference<>();
    final NodeTrx writer = session.beginNodeTrx();
    final Thread thread = new Thread(() -> {
      change(writer);
      idle.countDown();
      try {
        end.await();
        change(writer);
      } catch (final InterruptedException | RuntimeException failure) {
        next.set(failure);
      }
    });
    thread.start();
    idle.await();
    session.close();
    end.countDown();
    thread.join();
    assertEquals(IllegalStateException.class, next.get().getClass(), () -> "next change: " + next.get());
    assertOnlyBaseIsStored(format);
  }

  /**
   * Clauses 1, 2, 3 and 5. The close asks for its turn while the load is in the middle of its input.
   * It gets it at the end of the load or before the next record, and then nothing of the load is
   * stored.
   */
  @ParameterizedTest
  @EnumSource(Load.class)
  void aCloseBesideALoadDiscardsIt(final Load load) throws Exception {
    final String resource = resourceFor(load);
    final ResourceSession<?, ?> session = open(load.format, resource);
    closeTimeout(session, LONG);
    final NodeTrx writer = session.beginNodeTrx();
    final CompletableFuture<Void> close = new CompletableFuture<>();
    final AtomicBoolean closedInTheMiddle = new AtomicBoolean();
    final AtomicBoolean reachedTheEnd = new AtomicBoolean();
    final AtomicBoolean closedAtTheEnd = new AtomicBoolean();
    final Reader input = new PausingReader(document(load.format), () -> {
      startClose(session, close);
      awaitWaiting(writer, close);
      closedInTheMiddle.set(close.isDone() || writer.isClosed());
    }, () -> {
      reachedTheEnd.set(true);
      closedAtTheEnd.set(close.isDone() || writer.isClosed());
    });
    if (load.whole) {
      load(load, writer, input);
      assertTrue(reachedTheEnd.get());
      assertFalse(closedAtTheEnd.get(), "the close must not end before the load");
    } else {
      assertThrows(IllegalStateException.class, () -> load(load, writer, input));
      assertFalse(reachedTheEnd.get(), "the load must end when the close had its turn");
    }
    assertFalse(closedInTheMiddle.get(), "the close must not end inside a record");
    close.get(60, TimeUnit.SECONDS);
    assertTrue(writer.isClosed());
    try (ResourceSession<?, ?> reopened = open(load.format, resource);
        NodeReadOnlyTrx reader = reopened.beginNodeReadOnlyTrx()) {
      assertEquals(0, reader.getRevisionNumber(), "nothing of the load was committed");
      assertEquals(0, reader.getChildCount());
    }
  }

  /** Clause 3: a connection that stalls in the middle of a document holds up no close. */
  @ParameterizedTest
  @CsvSource({"true,false", "true,true", "false,false", "false,true"})
  void aCloseDoesNotWaitForInputThatStalls(final boolean subtree, final boolean atOnce) throws Exception {
    final JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE);
    closeTimeout(session, LONG);
    final JsonNodeTrx writer = session.beginNodeTrx();
    final CompletableFuture<Void> close = new CompletableFuture<>();
    final AtomicBoolean closedWhileStalled = new AtomicBoolean();
    final AtomicBoolean ownCloseRefused = new AtomicBoolean();
    final String document = document(Format.JSON);
    final Reader input = new PausingReader(document, atOnce
        ? 0
        : document.length() / 2, () -> {
          ownCloseRefused.set(assertThrows(IllegalStateException.class, session::close) != null);
          startClose(session, close);
          close.orTimeout(9, TimeUnit.SECONDS).join();
          closedWhileStalled.set(writer.isClosed());
        }, () -> {
        });
    assertThrows(IllegalStateException.class, () -> loadWaiting(subtree, writer, input));
    assertTrue(ownCloseRefused.get(), "the input cannot close the load that reads it");
    assertTrue(closedWhileStalled.get());
    try (JsonResourceSession reopened = json.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeReadOnlyTrx reader = reopened.beginNodeReadOnlyTrx()) {
      assertEquals(0, reader.getRevisionNumber());
      assertEquals(0, reader.getChildCount());
    }
  }

  /** Clause 3: a half-loaded document is not committed while its input stalls. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void inputThatStallsLetsNoCommitIn(final boolean subtree) throws Exception {
    try (JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx(1, TimeUnit.MILLISECONDS)) {
      final AtomicInteger before = new AtomicInteger(-1);
      final AtomicInteger after = new AtomicInteger();
      loadWaiting(subtree, writer, new PausingReader(document(Format.JSON), () -> {
        before.set(session.getMostRecentRevisionNumber());
        while (!writer.isClosed() && !((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) writer).lock.isAwaited()) {
          Thread.onSpinWait();
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        after.set(session.getMostRecentRevisionNumber());
      }, () -> {
      }));
      assertEquals(before.get(), after.get(), "a timed commit has stored half a document");
      writer.commit();
      assertHasAllRecords(writer);
    }
  }

  /**
   * Clause 2: a close that is refused while the input stalls, for uncommitted work here, changes
   * nothing.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLoadGoesOnAfterARefusedClose(final boolean subtree) throws Exception {
    try (JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      final AtomicReference<Throwable> refusal = new AtomicReference<>();
      loadWaiting(subtree, writer,
          new PausingReader(document(Format.JSON),
              () -> refusal.set(
                  CompletableFuture.supplyAsync(() -> assertThrows(SirixUsageException.class, writer::close)).join()),
              () -> {
              }));
      assertNotNull(refusal.get());
      writer.commit();
      assertHasAllRecords(writer);
    }
  }

  private static void assertHasAllRecords(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    toFirstChild(writer);
    assertEquals(RECORDS, writer.getChildCount());
  }


  private static void loadWaiting(final boolean subtree, final JsonNodeTrx writer, final Reader input) {
    final WaitingJsonReader json = new WaitingJsonReader(input);
    if (subtree) {
      writer.insertSubtreeAsFirstChild(json, JsonNodeTrx.Commit.NO);
    } else {
      new JsonShredder.Builder(writer, json, InsertPosition.AS_FIRST_CHILD).build().call();
    }
  }

  /** Clause 6: a database handle that cannot close its writer closes nothing else either. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void aHandleThatIsNotClosedKeepsAllItsSessions(final Format format) {
    final Database<?> handle = format == Format.JSON
        ? json
        : xml;
    final List<ResourceSession<?, ?>> idle = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      handle.createResource(ResourceConfiguration.newBuilder("idle" + i).build());
      idle.add(handle.beginResourceSession("idle" + i));
    }
    try (NodeTrx writer = open(format).beginNodeTrx()) {
      writer.runLocked(() -> assertThrows(IllegalStateException.class, handle::close));
      assertTrue(handle.isOpen());
      for (final ResourceSession<?, ?> session : idle) {
        assertFalse(session.isClosed());
      }
      change(writer);
      writer.commit();
    }
    handle.close();
    assertTrue(idle.getFirst().isClosed());
  }

  /**
   * A bulk load builds a document of its own: it adds nothing to one that has content, and holds
   * nothing then.
   */
  @Test
  void aBulkLoadRefusesADocumentWithContentAndLeavesTheWriterFree() throws Exception {
    try (JsonResourceSession session = json.beginResourceSession(resourceFor(Load.BULK));
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      writer.commit();
      final long nodes = writer.getMaxNodeKey();
      assertThrows(IllegalStateException.class,
          () -> BulkJsonTreeAssembler.assemble(writer, new StringReader("[1,2]")));
      assertEquals(nodes, writer.getMaxNodeKey());
      ((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) writer).lock.assertCanClose();
    }
  }

  /** Clause 3: a load record by record does not hold up the timed commits of its writer. */
  @ParameterizedTest
  @EnumSource(value = Load.class, names = ".*_SHREDDER", mode = EnumSource.Mode.MATCH_ALL)
  void aTimedCommitRunsBetweenTheRecordsOfALoad(final Load load) throws Exception {
    try (ResourceSession<?, ?> session = open(load.format, JsonTestHelper.RESOURCE);
        NodeTrx writer = session.beginNodeTrx(1, TimeUnit.MILLISECONDS)) {
      final TransactionExecutionLock lock = ((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) writer).lock;
      final AtomicInteger committedAtTheEnd = new AtomicInteger();
      final AtomicInteger committedInTheMiddle = new AtomicInteger();
      load(load, writer, new PausingReader(document(load.format), () -> {
        committedInTheMiddle.set(session.getMostRecentRevisionNumber());
        while (!lock.isAwaited()) {
          Thread.onSpinWait();
        }
      }, () -> committedAtTheEnd.set(session.getMostRecentRevisionNumber())));
      assertTrue(committedAtTheEnd.get() > committedInTheMiddle.get(), "the timer waited for the whole load");
      writer.commit();
    }
    try (ResourceSession<?, ?> session = open(load.format, JsonTestHelper.RESOURCE);
        NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      toFirstChild(reader);
      assertEquals(RECORDS, reader.getChildCount(), "the commits in between must lose no record");
    }
  }

  /**
   * A close beside a writer whose commits or page writes run in the background keeps every revision
   * whole.
   */
  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, names = {"KEEP_OPEN_ASYNC_COMMIT", "KEEP_OPEN_ASYNC_FLUSH"})
  void aCloseBesideAsynchronousCommitsKeepsEveryRevisionWhole(final AfterCommitState state) throws Exception {
    commitBase(Format.JSON);
    int stored = 1;
    for (int close = 0; close < ASYNC_CLOSES; close++) {
      final JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE);
      closeTimeout(session, LONG);
      final JsonNodeTrx writer = session.beginNodeTrx(64, state);
      final CountDownLatch writing = new CountDownLatch(1);
      final AtomicReference<Throwable> end = new AtomicReference<>();
      final int first = close * 1_000_000;
      final Thread thread = new Thread(() -> end.set(insertUntilRefused(writer, first, writing)));
      thread.start();
      writing.await();
      for (int spin = close * 200; spin > 0; spin--) {
        Thread.onSpinWait();
      }
      session.close();
      thread.join();
      assertThrows(IllegalStateException.class, () -> writer.insertNumberValueAsFirstChild(0),
          () -> "the writer ended with " + end.get());
      stored = assertEveryRevisionIsWhole(stored);
    }
    if (state == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
      assertTrue(stored > 1, "no commit ran beside a close, so the test showed nothing");
    } else {
      assertEquals(1, stored, "this writer writes pages ahead in the background and commits nothing by itself");
    }
  }

  /**
   * Clause 5 for indexes: creating, preparing and dropping one takes its turn like any other change.
   */
  @ParameterizedTest
  @EnumSource(Format.class)
  void indexesAreCreatedAndDroppedInTurn(final Format format) {
    final IndexDef name = IndexDefs.createNameIdxDef(0, dbType(format));
    final IndexDef projection = IndexDefs.createProjectionIdxDef(path(format, "/[]", "/r"),
        List.of(path(format, "/[]/a", "/r/a")), List.of(Type.INR), 0, dbType(format));
    try (ResourceSession<?, ?> session = open(format); NodeTrx writer = session.beginNodeTrx()) {
      if (writer instanceof final JsonNodeTrx json) {
        final JsonIndexController indexes =
            ((JsonResourceSession) session).getWtxIndexController(writer.getRevisionNumber());
        assertTakesItsTurn(writer, () -> indexes.createProjectionIndexAtLoadStart(projection, json, 1));
        assertTakesItsTurn(writer, () -> assertSame(indexes, indexes.createIndexes(Set.of(name), json)));
        assertTakesItsTurn(writer, () -> assertSame(indexes, indexes.dropIndexes(Set.of(name), json)));
      } else {
        final XmlNodeTrx xml = (XmlNodeTrx) writer;
        final XmlIndexController indexes =
            ((XmlResourceSession) session).getWtxIndexController(writer.getRevisionNumber());
        assertTakesItsTurn(writer, () -> indexes.createProjectionIndexAtLoadStart(projection, xml, 1));
        assertTakesItsTurn(writer, () -> assertSame(indexes, indexes.createIndexes(Set.of(name), xml)));
        assertTakesItsTurn(writer, () -> assertSame(indexes, indexes.dropIndexes(Set.of(name), xml)));
      }
      writer.rollback();
    }
  }

  private static void assertTakesItsTurn(final NodeTrx writer, final Runnable indexChange) {
    final CompletableFuture<Void> done = new CompletableFuture<>();
    writer.runLocked(() -> {
      new Thread(() -> {
        try {
          indexChange.run();
          done.complete(null);
        } catch (final RuntimeException | Error failure) {
          done.completeExceptionally(failure);
        }
      }).start();
      awaitWaiting(writer, done);
      assertFalse(done.isDone(), "an index changed while another change held the transaction");
    });
    done.join();
  }

  private static IndexDef.DbType dbType(final Format format) {
    return format == Format.JSON
        ? IndexDef.DbType.JSON
        : IndexDef.DbType.XML;
  }

  private static Path<QNm> path(final Format format, final String json, final String xml) {
    return format == Format.JSON
        ? Path.parse(json, PathParser.Type.JSON)
        : Path.parse(xml, PathParser.Type.XML);
  }

  /** The end of an XML atomic scope is the end of the change it forms. */
  @Test
  void aCloseWaitsForAnAtomicScope() throws Exception {
    commitBase(Format.XML);
    final XmlResourceSession session = xml.beginResourceSession(XmlTestHelper.RESOURCE);
    closeTimeout(session, LONG);
    final XmlNodeTrx writer = session.beginNodeTrx();
    final CompletableFuture<Void> close = new CompletableFuture<>();
    writer.beginAtomicOperation();
    try {
      change(writer);
      startClose(session, close);
      awaitWaiting(writer, close);
      change(writer);
      assertFalse(writer.isClosed());
    } finally {
      writer.endAtomicOperation();
    }
    close.get(60, TimeUnit.SECONDS);
    assertOnlyBaseIsStored(Format.XML);
  }

  private static Throwable insertUntilRefused(final JsonNodeTrx writer, final int first, final CountDownLatch writing) {
    try {
      for (int i = 0;; i++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsFirstChild(first + i);
        if (i == 300) {
          writing.countDown();
        }
      }
    } catch (final RuntimeException | AssertionError failure) {
      writing.countDown();
      return failure;
    }
  }

  /**
   * @return the most recent revision; each adds numbers in front and none is lost, torn or changed
   */
  private int assertEveryRevisionIsWhole(final int from) {
    Databases.clearGlobalCaches();
    try (JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE)) {
      final int last = session.getMostRecentRevisionNumber();
      long before = -1;
      for (int revision = from; revision <= last; revision++) {
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          reader.moveToFirstChild();
          final long children = reader.getChildCount();
          assertTrue(children >= before, "revision " + revision + " lost records");
          before = children;
          long seen = 0;
          int previous = Integer.MAX_VALUE;
          for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
            final int value = reader.getNumberValue().intValue();
            assertTrue(value / 1_000_000 != previous / 1_000_000 || value == previous - 1,
                "revision " + revision + " has a gap before " + previous);
            previous = value;
            seen++;
          }
          assertEquals(children, seen, "revision " + revision);
        }
      }
      return last;
    }
  }

  private static void load(final Load load, final NodeTrx writer, final Reader input) throws Exception {
    switch (load) {
      case SUBTREE -> ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(new JsonReader(input), JsonNodeTrx.Commit.NO);
      case JSON_SHREDDER ->
        new JsonShredder.Builder((JsonNodeTrx) writer, new JsonReader(input), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                            .call();
      case JACKSON_SHREDDER -> new JacksonJsonShredder.Builder((JsonNodeTrx) writer,
          new JsonFactory().createParser(input), InsertPosition.AS_FIRST_CHILD).build().call();
      case JSON_LINES -> new JacksonJsonShredder.Builder((JsonNodeTrx) writer, new JsonFactory().createParser(input),
          InsertPosition.AS_FIRST_CHILD).ldjsonMode().build().call();
      case BULK -> BulkJsonTreeAssembler.assemble((JsonNodeTrx) writer, input);
      case PARALLEL_BULK -> ParallelBulkJsonImporter.assemble((JsonNodeTrx) writer, input, 4096, 2);
      case XML_SUBTREE -> ((XmlNodeTrx) writer).insertSubtreeAsFirstChild(
          XMLInputFactory.newInstance().createXMLEventReader(input), XmlNodeTrx.Commit.No);
      case XML_SHREDDER -> new XmlShredder.Builder((XmlNodeTrx) writer,
          XMLInputFactory.newInstance().createXMLEventReader(input), InsertPosition.AS_FIRST_CHILD).build().call();
    }
  }

  private static String document(final Format format) {
    final StringBuilder document = new StringBuilder(format == Format.JSON
        ? "["
        : "<r>");
    for (int i = 0; i < RECORDS; i++) {
      if (format == Format.JSON) {
        document.append(i == 0
            ? ""
            : ",").append(i);
      } else {
        document.append("<e/>");
      }
    }
    return document.append(format == Format.JSON
        ? "]"
        : "</r>").toString();
  }

  private static void change(final NodeTrx writer) {
    if (writer instanceof final JsonNodeTrx json) {
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertNumberValueAsFirstChild(7);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("e"));
    }
  }

  /** One array or element with one child, as revision 1. */
  private void commitBase(final Format format) {
    if (format == Format.JSON) {
      try (JsonResourceSession session = json.beginResourceSession(JsonTestHelper.RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[-1]"));
      }
    } else {
      try (XmlResourceSession session = xml.beginResourceSession(XmlTestHelper.RESOURCE);
          XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><b/></r>"));
      }
    }
  }

  private void assertOnlyBaseIsStored(final Format format) {
    Databases.clearGlobalCaches();
    try (ResourceSession<?, ?> session = open(format); NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(1, reader.getRevisionNumber());
      toFirstChild(reader);
      assertEquals(1, reader.getChildCount());
    }
  }

  /** The sequential bulk load takes no resource that keeps the history of its nodes. */
  private String resourceFor(final Load load) {
    if (load != Load.BULK) {
      return JsonTestHelper.RESOURCE;
    }
    final String name = "withoutHistory";
    json.createResource(ResourceConfiguration.newBuilder(name).storeNodeHistory(false).build());
    return name;
  }

  private static void toFirstChild(final NodeReadOnlyTrx reader) {
    assertTrue(((NodeCursor) reader).moveToFirstChild());
  }

  private ResourceSession<?, ?> open(final Format format) {
    return open(format, JsonTestHelper.RESOURCE);
  }

  /** Both helpers give their resource the same name. */
  private ResourceSession<?, ?> open(final Format format, final String resource) {
    return format == Format.JSON
        ? json.beginResourceSession(resource)
        : xml.beginResourceSession(resource);
  }

  private static void closeTimeout(final ResourceSession<?, ?> session, final Duration timeout) {
    ((InternalResourceSession<?, ?>) session).getNotifications().setCloseTimeout(timeout);
  }

  private static void startClose(final ResourceSession<?, ?> session, final CompletableFuture<Void> end) {
    new Thread(() -> {
      try {
        session.close();
        end.complete(null);
      } catch (final RuntimeException | Error failure) {
        end.completeExceptionally(failure);
      }
    }).start();
  }

  /** Returns when the close waits for the change, or has ended although it had to wait. */
  private static void awaitWaiting(final NodeTrx writer, final CompletableFuture<Void> close) {
    final TransactionExecutionLock lock = ((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) writer).lock;
    while (!lock.isAwaited() && !close.isDone()) {
      Thread.onSpinWait();
    }
  }

  /** Runs one action in the middle of its text and one before it hands out the last of it. */
  private static final class PausingReader extends Reader {
    private final StringReader text;
    private final int length;
    private final int middle;
    private final Runnable inTheMiddle;
    private final Runnable atTheEnd;
    private int read;
    private boolean paused;

    PausingReader(final String text, final Runnable inTheMiddle, final Runnable atTheEnd) {
      this(text, text.length() / 2, inTheMiddle, atTheEnd);
    }

    PausingReader(final String text, final int middle, final Runnable inTheMiddle, final Runnable atTheEnd) {
      this.text = new StringReader(text);
      this.length = text.length();
      this.middle = middle;
      this.inTheMiddle = inTheMiddle;
      this.atTheEnd = atTheEnd;
    }

    @Override
    public int read(final char[] target, final int offset, final int wanted) throws IOException {
      if (!paused && read >= middle) {
        paused = true;
        inTheMiddle.run();
      }
      final int count = text.read(target, offset, Math.min(wanted, 1024));
      if (count > 0) {
        read += count;
        if (read == length) {
          atTheEnd.run();
        }
      }
      return count;
    }

    @Override
    public void close() {
      text.close();
    }
  }
}
