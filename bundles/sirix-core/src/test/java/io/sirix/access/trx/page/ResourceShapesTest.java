/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.Reader;
import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** FMT-267: a table that a process keeps is not read again. Counts the pages that are read. */
@Verifies("FMT-267")
final class ResourceShapesTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("shapes").build();

  private final Map<Long, ShapeTablePage> file = new HashMap<>();
  private final AtomicInteger reads = new AtomicInteger();
  private final Reader reader = mock(Reader.class);
  private final List<PageReference> heads = new ArrayList<>();
  private final List<ShapeTable> tables = new ArrayList<>();

  @BeforeEach
  void readFromTheMap() {
    when(reader.read(any(PageReference.class), any(ResourceConfiguration.class))).thenAnswer(call -> {
      reads.incrementAndGet();
      return file.get(call.<PageReference>getArgument(0).getKey());
    });
  }

  /** Commits that add one shape each, 4 kB apart. */
  private void commit(final int revisions) {
    ShapeTable table = ShapeTable.EMPTY;
    for (int revision = 0; revision < revisions; revision++) {
      final ShapeAppender appender = new ShapeAppender(table);
      ShapeFixture.add(appender, ShapeFixture.named(revision));
      final ShapeTablePage page = appender.page();
      final PageReference head = new PageReference().setKey(8_192L + 4_096L * revision);
      head.setHash(revision + 1L);
      file.put(head.getKey(), page);
      table = appender.storedTable(page, head);
      heads.add(head);
      tables.add(table);
    }
  }

  private int readsOf(final ResourceShapes shapes, final int revision) {
    final int before = reads.get();
    assertEquals(revision + 1, shapes.table(heads.get(revision), reader, CONFIG).size());
    return reads.get() - before;
  }

  @Test
  void theTablesOfSeveralRevisionsAreReadOnce() {
    commit(8);
    final ResourceShapes shapes = new ResourceShapes();
    for (int revision = 0; revision < 8; revision++) {
      assertTrue(readsOf(shapes, revision) > 0);
    }
    for (int round = 0; round < 3; round++) {
      for (int revision = 0; revision < 8; revision++) {
        assertEquals(0, readsOf(shapes, revision), "revision " + revision);
      }
    }
  }

  @Test
  void theTableWithTheMostShapesIsKeptWhateverOlderOnesAreRead() {
    commit(400);
    final ResourceShapes shapes = new ResourceShapes();
    assertTrue(readsOf(shapes, 399) > 0);
    for (int revision = 0; revision < 399; revision++) {
      readsOf(shapes, revision);
    }
    assertEquals(0, readsOf(shapes, 399));
  }

  @Test
  void whatACommitHasWrittenIsNotRead() {
    commit(3);
    final ResourceShapes shapes = new ResourceShapes();
    for (int revision = 0; revision < 3; revision++) {
      shapes.publish(heads.get(revision), tables.get(revision));
    }
    for (int revision = 0; revision < 3; revision++) {
      assertSame(tables.get(revision), shapes.table(heads.get(revision), reader, CONFIG));
    }
    assertEquals(0, reads.get());
    shapes.forget();
    assertTrue(readsOf(shapes, 2) > 0);
  }

  @Test
  void twoThreadsThatNeedATableReadItOnce() throws Exception {
    commit(1);
    final CountDownLatch inRead = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    when(reader.read(any(PageReference.class), any(ResourceConfiguration.class))).thenAnswer(call -> {
      reads.incrementAndGet();
      inRead.countDown();
      assertTrue(goOn.await(60, TimeUnit.SECONDS));
      return file.get(call.<PageReference>getArgument(0).getKey());
    });
    final ResourceShapes shapes = new ResourceShapes();
    final CompletableFuture<ShapeTable> first = new CompletableFuture<>();
    final CompletableFuture<ShapeTable> second = new CompletableFuture<>();
    Thread.ofPlatform().start(() -> first.complete(shapes.table(heads.getFirst(), reader, CONFIG)));
    assertTrue(inRead.await(60, TimeUnit.SECONDS));
    final Thread waiting =
        Thread.ofPlatform().start(() -> second.complete(shapes.table(heads.getFirst(), reader, CONFIG)));
    while (waiting.isAlive() && waiting.getState() != Thread.State.BLOCKED) {
      Thread.onSpinWait();
    }
    goOn.countDown();
    assertSame(first.get(60, TimeUnit.SECONDS), second.get(60, TimeUnit.SECONDS));
    assertEquals(1, reads.get());
  }

  /** Commits whose segments get smaller, so that the table of the last one has three. @return where it is stored */
  private PageReference commitThreeSegments() {
    ShapeTable table = ShapeTable.EMPTY;
    int name = 0;
    for (final int added : new int[] {40, 20, 9}) {
      final ShapeAppender appender = new ShapeAppender(table);
      for (int i = 0; i < added; i++) {
        ShapeFixture.add(appender, ShapeFixture.named(name++));
      }
      final ShapeTablePage page = appender.page();
      final PageReference head = new PageReference().setKey(8_192L + 4_096L * heads.size());
      head.setHash(heads.size() + 1L);
      file.put(head.getKey(), page);
      table = appender.storedTable(page, head);
      heads.add(head);
      tables.add(table);
    }
    return heads.getLast();
  }

  /**
   * The table outlives the transaction that asked for it first, and an older segment is read when somebody names a shape of it. The
   * reader of that transaction is closed by then, so the resource opens one for the page and closes it.
   */
  @Test
  void anOlderSegmentIsReadWithoutTheTransactionThatAskedFirst() {
    final PageReference head = commitThreeSegments();
    final List<Reader> opened = new ArrayList<>();
    final ResourceShapes shapes = new ResourceShapes(() -> {
      final Reader own = mock(Reader.class);
      when(own.read(any(PageReference.class), any(ResourceConfiguration.class)))
          .thenAnswer(call -> file.get(call.<PageReference>getArgument(0).getKey()));
      opened.add(own);
      return own;
    });
    final ShapeTable table = shapes.table(head, reader, CONFIG);
    assertEquals(1, reads.get(), "the newest page");
    when(reader.read(any(PageReference.class), any(ResourceConfiguration.class))).thenThrow(new IllegalStateException("closed"));

    assertEquals(ShapeFixture.shapes(tables.getLast()), ShapeFixture.shapes(table));

    assertEquals(2, opened.size(), "a reader for each of the two older segments");
    opened.forEach(own -> verify(own).close());
  }

  /** A resource that is read by one transaction only has no reader of its own. */
  @Test
  void withoutAReaderOfTheResourceTheOneThatAskedReads() {
    final PageReference head = commitThreeSegments();
    final ShapeTable table = new ResourceShapes().table(head, reader, CONFIG);
    assertEquals(ShapeFixture.shapes(tables.getLast()), ShapeFixture.shapes(table));
    assertEquals(3, reads.get());
  }

  /** A writer needs all shapes. What the first one has loaded serves the next one and every reader, for the newest table and for an older one. */
  @Test
  void aTableThatAWriterHasLoadedIsThereForAllOthers() {
    commitThreeSegments();
    for (int revision = 2; revision >= 0; revision--) {
      final ResourceShapes shapes = new ResourceShapes();
      assertFalse(shapes.table(heads.getLast(), reader, CONFIG).isComplete(), "nobody has asked for its shapes");
      final PageReference head = heads.get(revision);
      final ShapeTable asRead = shapes.table(head, reader, CONFIG);
      shapes.appender(head, asRead);
      final ShapeTable loaded = shapes.table(head, reader, CONFIG);
      assertTrue(loaded.isComplete(), "revision " + revision);
      assertEquals(ShapeFixture.shapes(tables.get(revision)), ShapeFixture.shapes(loaded));
      final int before = reads.get();
      shapes.appender(head, asRead);
      assertSame(loaded, shapes.table(head, reader, CONFIG), "nothing is loaded again");
      assertEquals(before, reads.get());
    }
  }

  /** The table that a writer has loaded is the one that stays, whatever older ones are read, and one of an older revision does not take its place. */
  @Test
  void theTableOfAWriterIsKeptAsTheNewest() {
    commit(400);
    final ResourceShapes unknown = new ResourceShapes();
    final ShapeTable newest = unknown.table(heads.getLast(), reader, CONFIG);
    unknown.forget();
    unknown.appender(heads.getLast(), newest);
    final ResourceShapes known = new ResourceShapes();
    assertTrue(readsOf(known, 399) > 0);
    known.appender(heads.get(300), known.table(heads.get(300), reader, CONFIG));
    for (final ResourceShapes shapes : List.of(unknown, known)) {
      for (int revision = 0; revision < 399; revision++) {
        readsOf(shapes, revision);
      }
      assertEquals(0, readsOf(shapes, 399));
    }
  }
}
