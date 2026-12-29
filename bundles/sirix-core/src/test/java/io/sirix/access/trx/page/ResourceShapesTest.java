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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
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
}
