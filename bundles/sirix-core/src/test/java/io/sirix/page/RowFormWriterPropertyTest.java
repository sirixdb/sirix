/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.LE;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeCredits;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import io.sirix.utils.FSSTCompressor;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-265: a page gets the form, the image and the shapes that a writer gives it which makes both images of each
 * page and compares them. Pages follow each other on one table of shapes and one set of accounts, so that a
 * difference in what a page leaves behind shows in the pages after it.
 */
@Verifies("FMT-265")
final class RowFormWriterPropertyTest {

  private static final int SEQUENCES = Integer.getInteger("sirix.rowform.choices", 60);
  private static final int PAGES = 12;
  private static final byte[] SYMBOLS = symbols();
  /** A record that no row form gives back (FMT-265). */
  private static final byte[] GENERAL_FORM = {30, 2, 3, 0, 2, 4, 0, 4, 'z', 'z'};

  /** What came out, to see that a run has met every case. */
  private enum Outcome {
    ROWS, SLOTTED, NO_ROW_FORM, NO_SHAPE_SHARED, NEAR_THE_LIMIT, PAID_BY_OTHERS, COMPRESSED_ROWS, COMPRESSED_SLOTTED
  }

  private static final Map<Outcome, Integer> OUTCOMES = new EnumMap<>(Outcome.class);

  @AfterAll
  static void everyCaseHasBeenMet() {
    System.out.println("ROW_FORM_CHOICES " + OUTCOMES);
    for (final Outcome outcome : Outcome.values()) {
      assertTrue(OUTCOMES.getOrDefault(outcome, 0) >= 20, "too few of " + outcome + ": " + OUTCOMES);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void aPageGetsWhatTheComparisonOfBothImagesSays(final int part) throws IOException {
    for (int sequence = 0; sequence < SEQUENCES; sequence++) {
      final long seed = 4L * sequence + part;
      final Random random = new Random(seed);
      final ShapeCredits expectedCredits = new ShapeCredits();
      final ShapeAppender expected = new ShapeAppender(ShapeTable.EMPTY, expectedCredits);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY, new ShapeCredits());
      final int style = random.nextInt(4);
      for (int number = 0; number < PAGES; number++) {
        final long pageKey = random.nextInt(3) == 0
            ? number
            : random.nextInt(1 << 20);
        final List<RowRecordFixture> records = style == 0
            ? RowPageFixture.randomWithLabels(random, pageKey)
            : document(random, pageKey, style);
        final byte @Nullable [] table = random.nextInt(3) == 0
            ? SYMBOLS
            : null;
        final boolean withoutRowForm = random.nextInt(12) == 0;
        final String where = "seed " + seed + ", page " + number;
        final long salt = random.nextLong() | 1;

        final KeyValueLeafPage other = page(pageKey, records, table, salt, withoutRowForm);
        final byte[] slotted = image(RowPageFixture.config(records), other, null, null);
        final long known = RowPageFixture.bytesWithoutBody(other);
        other.close();
        final BytesOut<?> plain = Bytes.elasticOffHeapByteBuffer();
        // The records of the page before any compression, so this way needs nothing that knows about it.
        final KeyValueLeafPage raw = page(pageKey, records, null, salt, withoutRowForm);
        final String declined = RowFormChoice.write(plain, raw, salt, expected, slotted.length,
            known);
        raw.close();
        final byte[] right = declined == null
            ? plain.toByteArray()
            : slotted;

        final boolean rowsFirst = random.nextBoolean();
        final KeyValueLeafPage written = page(pageKey, records, table, salt, withoutRowForm);
        final byte[] image = image(RowPageFixture.config(records), written, shapes, rowsFirst);
        written.close();
        assertEquals(right[0], image[0], () -> where + ", form, rows first " + rowsFirst + ", " + declined);
        assertArrayEquals(right, image, () -> where + ", rows first " + rowsFirst + ", " + declined);
        assertEquals(expected.table().size(), shapes.table().size(), where);
        count(declined, right, slotted, table);
      }
      assertArrayEquals(bytes(expected), bytes(shapes), "seed " + seed + ", shapes");
    }
  }

  private static byte[] bytes(final ShapeAppender shapes) {
    return shapes.hasNewShapes()
        ? shapes.page().shapeBytes()
        : new byte[0];
  }

  private static void count(final @Nullable String declined, final byte[] right, final byte[] slotted,
      final byte @Nullable [] table) {
    final boolean rows = declined == null;
    if (RowPageEncoder.NO_SHAPE_SHARED.equals(declined)) {
      OUTCOMES.merge(Outcome.NO_SHAPE_SHARED, 1, Integer::sum);
      return;
    }
    if (!rows && !"the row form takes more than the slotted one".equals(declined)) {
      OUTCOMES.merge(Outcome.NO_ROW_FORM, 1, Integer::sum);
      return;
    }
    OUTCOMES.merge(rows
        ? Outcome.ROWS
        : Outcome.SLOTTED, 1, Integer::sum);
    if (table != null) {
      OUTCOMES.merge(rows
          ? Outcome.COMPRESSED_ROWS
          : Outcome.COMPRESSED_SLOTTED, 1, Integer::sum);
    }
    final long rowBytes = 10L + RowPageEncoder.current().bodyBytes();
    if (Math.abs(rowBytes - slotted.length) * 100 < slotted.length * 3L) {
      OUTCOMES.merge(Outcome.NEAR_THE_LIMIT, 1, Integer::sum);
    }
    if (rows && right.length * 100L > slotted.length * 90L) {
      OUTCOMES.merge(Outcome.PAID_BY_OTHERS, 1, Integer::sum);
    }
  }

  private static KeyValueLeafPage page(final long pageKey, final List<RowRecordFixture> records,
      final byte @Nullable [] table, final long salt, final boolean withoutRowForm) {
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, 3, records);
    if (withoutRowForm) {
      page.setSlotWithNodeKind(MemorySegment.ofArray(GENERAL_FORM), 1_023, 0);
    }
    if (table != null) {
      page.setFsstSymbolTable(table);
      page.setFsstSymbolTableId(1);
    }
    page.getSlottedPage().set(LE.LONG, PageLayout.OFF_SALT, salt);
    return page;
  }

  /** The image that the writer makes. Which codec the slotted form tries first depends on the pages before. */
  private static byte[] image(final ResourceConfiguration config, final KeyValueLeafPage page,
      final @Nullable ShapeAppender shapes, final @Nullable Boolean rowsFirst) throws IOException {
    PageKind.resetStickyCodecElectionForCurrentThread();
    if (shapes != null) {
      final Guess guess = new Guess();
      guess.learn(page.getCachedPopulatedCount(), Boolean.TRUE.equals(rowsFirst));
      page.setDocumentPageForms(new DocumentPageForms(() -> shapes, guess));
    }
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    new PagePersister().serializePage(config, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  /** One table for the pages of a revision, as a writer has it. */
  private static byte[] symbols() {
    final Random random = new Random(1);
    final List<byte[]> texts = new ArrayList<>();
    for (int i = 0; i < 4_000; i++) {
      texts.add(text(random, i, 200));
    }
    return FSSTCompressor.buildSymbolTable(texts);
  }

  /** Objects as documents have them: the fewer different fields and the shorter the texts, the better for rows. */
  private static List<RowRecordFixture> document(final Random random, final long pageKey, final int style) {
    final List<RowRecordFixture> records = new ArrayList<>();
    final long first = pageKey << 10;
    final int most = style == 1
        ? 1 + random.nextInt(60)
        : 200 + random.nextInt(824);
    final int names = 1 + random.nextInt(style == 3
        ? 60
        : 9);
    final int length = 1 + random.nextInt(random.nextInt(3) == 0
        ? 700
        : 40);
    final int fields = 1 + random.nextInt(12);
    final boolean ordered = random.nextBoolean();
    int slot = pageKey == 0
        ? 1
        : 0;
    while (records.size() < most && slot < 1_010) {
      final int children = ordered
          ? fields
          : 1 + random.nextInt(fields);
      final long object = first + slot;
      records.add(new RowRecordFixture(slot++, 24, new long[] {first + 1, object + children + 1, -1, object + 1,
          object + children}, children, children, 0, 0, -1, 1, null));
      for (int field = 0; field < children && slot < 1_024; field++) {
        final long key = first + slot;
        final int name = 1 + (ordered
            ? field % names
            : random.nextInt(names));
        final int kind = 48 + name % 3;
        final byte[] value = switch (kind) {
          case 48 -> new byte[] {(byte) random.nextInt(2)};
          case 49 -> RowRecordFixture.number(2 + name / 3 % 2, name % 2 == 0
              ? random.nextInt(1 << 1 + name % 30)
              : 1_000L * random.nextInt(50));
          default -> RowRecordFixture.text(text(random, name, length));
        };
        records.add(new RowRecordFixture(slot++, kind, new long[] {object, field + 1 < children
            ? key + 1
            : -1, field == 0
                ? -1
                : key - 1, -1, -1}, 0, 0, 100 + name, 200 + name, -1, 1, value));
      }
    }
    return records;
  }

  private static byte[] text(final Random random, final int name, final int length) {
    return switch (name % 5) {
      case 0 -> ("state " + random.nextInt(4)).getBytes(StandardCharsets.UTF_8);
      case 1 -> String.format("2024-%02d-%02dT%02d:00:00Z", 1 + random.nextInt(12), 1 + random.nextInt(28),
          random.nextInt(24)).getBytes(StandardCharsets.UTF_8);
      case 2 -> ("https://example.org/" + "path/".repeat(random.nextInt(Math.max(1, length / 20))) + random.nextInt(99))
          .getBytes(StandardCharsets.UTF_8);
      default -> {
        final byte[] text = new byte[random.nextInt(length)];
        for (int i = 0; i < text.length; i++) {
          text[i] = (byte) ('a' + random.nextInt(26));
        }
        yield text;
      }
    };
  }
}
