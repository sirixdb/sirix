/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-904 (import pin reservation and exhaustion), with the full reservation: JSON and XML imports
 * writing at least eight times a small storage-epoch intent-log bound, in plain transactions and
 * KEEP_OPEN_ASYNC_FLUSH, over a top-level array of 100,000 objects and a chain within the nesting
 * limit with more than one page of leaves between nested openings. Counters must show zero re-reads
 * for structural, count or hash work, spilling of other pages, and pinned frontier pages within the
 * reservation. The nesting limit is enforced, raising it grows the reservation, and the reservation
 * follows the active-path sizing including the pre-existing depth of the insertion point.
 *
 * <p>
 * The tiny-reservation cases are {@link ImportReservationExhaustionConformanceTest}; the intent-log
 * mechanics (pinned region, lazy pinning, unpinning, forwarding and retirement) are
 * {@link ImportPinRegionConformanceTest}.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
@Isolated
final class ImportPinReservationConformanceTest {

  /** TXN-904: "at least eight times a small storage-epoch intent-log bound". */
  static final int EPOCHS = 8;
  private static final int XML_TEST_LIMIT = 48;
  private static final String XML_DEPTH_PROPERTY = "jdk.xml.maxElementDepth";

  @TempDir
  Path temporary;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  enum Shape {
    WIDE, CHAIN
  }

  static String corpus(final CountModel model, final Shape shape) {
    return shape == Shape.WIDE
        ? CountCorpora.arrayOfObjects(model, 100_000)
        // 24 levels, 1,200 leaves each: more than one record page of leaves between nested openings.
        : CountCorpora.chain(model, 24, 1_200);
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final Shape shape : Shape.values()) {
        for (final AfterCommitState state : new AfterCommitState[] {AfterCommitState.KEEP_OPEN,
            AfterCommitState.KEEP_OPEN_ASYNC_FLUSH}) {
          for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
            cases.add(Arguments.of(model, shape, state, settings));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} {3}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-907"})
  @DisplayName("TXN-904: with the full reservation an import spilling eight epochs re-reads nothing and pins within it")
  void fullReservationMakesZeroReReads(final CountModel model, final Shape shape, final AfterCommitState state,
      final CountModel.Settings settings) throws Exception {
    withNestingLimit(model, configuredLimit(model), () -> {
      CountSeam.requireDiagnostics("TXN-904");
      final Path database = model.create(temporary, settings);
      StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, CountReference.host(model));
          writer.commit();
        }
        // KEEP_OPEN_ASYNC_FLUSH needs an auto-commit threshold to rotate; it publishes nothing until
        // commit.
        try (final NodeTrx writer = state == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
            ? session.beginNodeTrx(50_000, state)
            : session.beginNodeTrx(); final ImportProbe probe = ImportProbe.start()) {
          CountReference.moveToHostAnchor(writer);
          model.importAsFirstChild(writer, corpus(model, shape));
          assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= EPOCHS,
              "the import wrote at least eight storage-epoch bounds (other pages spilled)");
          probe.assertFits(model + " " + shape + " " + state);
          assertTrue(CountSeam.importPinEvents() > 0, "frontier pages joined the pinned region at the flushes");
          writer.commit();
          probe.assertFits("including the commit");
          model.assertExact(writer, "after the import and commit");
        }
      }
      model.assertEveryRevisionExactAfterColdReopen(database, "full reservation");
    });
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: an import within the configured nesting limit succeeds, one beyond it is refused")
  void nestingLimitIsEnforced(final CountModel model) throws Exception {
    withNestingLimit(model, configuredLimit(model), () -> {
      final Path database = model.create(temporary, CountModel.Settings.COUNTS_NONE);
      final int limit = configuredLimit(model);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        ((NodeCursor) writer).moveToDocumentRoot();
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? CountCorpora.jsonDepth(limit)
            : CountCorpora.xmlDepth(limit));
        model.assertExact(writer, "an import at the nesting limit");
        writer.rollback();
        ((NodeCursor) writer).moveToDocumentRoot();
        final String tooDeep = model == CountModel.JSON
            ? CountCorpora.jsonDepth(limit + 1)
            : CountCorpora.xmlDepth(limit + 1);
        try {
          final RuntimeException refusal = assertThrows(RuntimeException.class,
              () -> model.importAsFirstChild(writer, tooDeep), "an import beyond the nesting limit is refused");
          final StringBuilder messages = new StringBuilder();
          for (Throwable cause = refusal; cause != null; cause = cause.getCause()) {
            messages.append(cause.getMessage()).append(' ');
          }
          final String reason = messages.toString().toLowerCase(Locale.ROOT);
          assertTrue(reason.contains("depth") || reason.contains("nesting"), reason);
        } finally {
          writer.rollback();
        }
      }
    });
  }

  private static int configuredLimit(final CountModel model) {
    return model == CountModel.JSON
        ? CountSeam.JSON_NESTING_LIMIT
        : XML_TEST_LIMIT;
  }

  static void withNestingLimit(final CountModel model, final int limit, final CountSeam.ThrowingRunnable operation)
      throws Exception {
    CountSeam.withProperty(CountSeam.NESTING_LIMIT_PROPERTY, Integer.toString(limit), () -> {
      if (model == CountModel.XML) {
        CountSeam.withProperty(XML_DEPTH_PROPERTY, Integer.toString(limit), operation);
      } else {
        operation.run();
      }
    });
  }

  @Test
  void configuredXmlParserEnforcesTheFiniteTestLimit() throws Exception {
    withNestingLimit(CountModel.XML, XML_TEST_LIMIT, () -> {
      consumeXml(CountCorpora.xmlDepth(XML_TEST_LIMIT));
      assertThrows(XMLStreamException.class, () -> consumeXml(CountCorpora.xmlDepth(XML_TEST_LIMIT + 1)));
    });
  }

  private static void consumeXml(final String document) throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.createStringReader(document);
    try {
      while (reader.hasNext())
        reader.nextEvent();
    } finally {
      reader.close();
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: raising the nesting limit grows the reservation by the corresponding record-page frames")
  void raisingTheLimitGrowsTheReservation(final CountModel model) throws Exception {
    final int[] frames = new int[2];
    final int base = configuredLimit(model);
    final int[] limits = {base, base + 45};
    for (int i = 0; i < 2; i++) {
      final int limit = limits[i];
      final int index = i;
      final Path database =
          model.create(Files.createDirectories(temporary.resolve("limit" + limit)), CountModel.Settings.COUNTS_NONE);
      withNestingLimit(model, limit, () -> {
        try (final Database<?> db = model.open(database);
            final ResourceSession<?, ?> session = model.session(db);
            final NodeTrx writer = session.beginNodeTrx()) {
          ((NodeCursor) writer).moveToDocumentRoot();
          model.importAsFirstChild(writer, model == CountModel.JSON
              ? CountCorpora.jsonDepth(limit)
              : CountCorpora.xmlDepth(limit));
          frames[index] = CountSeam.importReservationFrames();
          model.assertExact(writer, "an import at the raised limit " + limit);
          writer.commit();
        }
      });
    }
    assertEquals(45, frames[1] - frames[0], "45 more nesting levels reserve 45 more record-page frames");
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: the reservation is (pre-existing depth of the insertion point + nesting limit + 2) frames")
  void reservationFollowsTheActivePathSizing(final CountModel model) throws Exception {
    withNestingLimit(model, configuredLimit(model), () -> {
      final Path database = model.create(temporary, CountModel.Settings.COUNTS_NONE);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? CountCorpora.jsonDepth(9)
            : CountCorpora.xmlDepth(9));
        writer.commit();
        final int limit = configuredLimit(model);
        final long[] anchors = new long[10];
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        for (int depth = 1; depth <= 9; depth++) {
          assertTrue(cursor.moveToFirstChild());
          anchors[depth] = cursor.getNodeKey();
        }
        final int[] frames = new int[10];
        for (int depth = 1; depth <= 9; depth += 4) {
          assertTrue(writer.moveTo(anchors[depth]));
          model.importAsFirstChild(writer, model == CountModel.JSON
              ? "[1]"
              : "<x/>");
          frames[depth] = CountSeam.importReservationFrames();
          // The specification does not say whether the document root counts towards the pre-existing
          // depth, so the absolute value may be one higher; the growth per level is exact.
          final int base = frames[depth] - depth;
          assertTrue(base == limit + 2 || base == limit + 3, "the insertion parent at depth " + depth
              + ": (pre-existing depth + " + limit + " + 2) frames, was " + frames[depth]);
        }
        assertEquals(4, frames[5] - frames[1]);
        assertEquals(4, frames[9] - frames[5]);
        writer.rollback();
      }
    });
  }
}
