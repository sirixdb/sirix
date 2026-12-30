/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.pax.StringRegion;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.RowSizeBound;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.stream.IntStream;
import java.util.Random;
import java.util.LinkedHashSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271: a bound of the row form decides about a page unless both forms are nearly equal in size. It must never be
 * above the size, or a page would get the wrong form, and it must be near it, or pages would be made in both forms for
 * nothing. What a column of values takes on a page is measured here as the difference to the page that has
 * {@code null} in its place. The bound has to know all of it but the parts named here.
 */
@Verifies("FMT-271")
final class RowSizeBoundPropertyTest {

  private static final String NO_DAY = "2024-02-30";
  private static final int INTEGER = 2;
  private static final int LONG = 3;
  private static final int NUMBER = 49;
  private static final int TEXT = 50;
  private static final int NULL = 51;

  private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss");
  private static final DateTimeFormatter MILLIS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS");

  /** A writer has one for all of its pages. */
  private static final RowSizeBound REUSED = new RowSizeBound();

  /** A field of an object, each on a path of its own: the values of all rows, and what they are. */
  private record Column(int kind, int tag, List<String> texts, long[] numbers) {

    static Column ofTexts(final List<String> texts) {
      return new Column(TEXT, 0, texts, new long[0]);
    }

    static Column ofNumbers(final int tag, final long[] numbers) {
      return new Column(NUMBER, tag, List.of(), numbers);
    }

    int size() {
      return kind == TEXT
          ? texts.size()
          : numbers.length;
    }

    byte[] value(final int row) {
      return kind == TEXT
          ? RowRecordFixture.text(texts.get(row))
          : RowRecordFixture.number(tag, numbers[row]);
    }
  }

  /** An object with a field for each column in every row; {@code null} in all fields if there is no value to be. */
  private static List<RowRecordFixture> records(final List<Column> columns, final boolean values) {
    final List<RowRecordFixture> records = new ArrayList<>();
    int slot = 1;
    for (int row = 0; row < columns.get(0).size(); row++) {
      final long object = slot;
      final int fields = columns.size();
      records.add(new RowRecordFixture(slot++, 24, new long[] {0, -1, -1, object + 1, object + fields}, fields, fields,
          0, 0, -1, 1, null));
      for (int field = 0; field < fields; field++) {
        final Column column = columns.get(field);
        records.add(new RowRecordFixture(slot++, values
            ? column.kind()
            : NULL, new long[] {object, -1, -1, -1, -1}, 0, 0, field + 1, field + 1, -1, 1, values
                ? column.value(row)
                : null));
      }
    }
    return records;
  }

  private static long bodyBytes(final List<RowRecordFixture> records) {
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
      final RowPageEncoder encoder = RowPageEncoder.current();
      assertNull(encoder.encode(page.getSlottedPage(), 0));
      return encoder.bodyBytes();
    }
  }

  /** What the regions of the slotted form tell of the page. */
  private static long boundBytes(final List<Column> columns) {
    final RowSizeBound bound = REUSED;
    bound.clear();
    final StringRegion.Encoder texts = new StringRegion.Encoder();
    final int most = columns.get(0).size() * columns.size();
    final long[] numbers = new long[most];
    final int[] paths = new int[most];
    final byte[] tags = new byte[most];
    int count = 0;
    for (int row = 0; row < columns.get(0).size(); row++) {
      for (int field = 0; field < columns.size(); field++) {
        final Column column = columns.get(field);
        if (column.kind() == TEXT) {
          texts.addValue(field + 1, column.texts().get(row).getBytes(StandardCharsets.UTF_8));
        } else {
          numbers[count] = column.numbers()[row];
          paths[count] = field + 1;
          tags[count++] = (byte) column.tag();
        }
      }
    }
    if (columns.stream().anyMatch(column -> column.kind() == TEXT)) {
      texts.addTo(bound);
    }
    if (count > 0) {
      bound.addNumbers(numbers, paths, tags, count);
    }
    return bound.bytes();
  }

  /**
   * @param unknown the bytes that the bound cannot know
   */
  private static void requireNear(final List<Column> columns, final long unknown) {
    final long body = bodyBytes(records(columns, true));
    final long bound = boundBytes(columns);
    assertTrue(bound <= body, () -> "above the size: " + bound + " of " + body + " " + columns);
    final long columnBytes = body - bodyBytes(records(columns, false));
    final long known = bound - new RowSizeBound().bytes();
    final long missing = columnBytes - known;
    assertTrue(missing >= 0 && missing <= unknown + 1, // the bits of all columns are rounded up to bytes once
        () -> "the columns take " + columnBytes + " bytes, the bound knows " + known + " " + columns);
    requireStop(columns, (int) body, REUSED.valueBytes(), unknown);
  }

  /**
   * The encoder gives a page up when it is certain to be too large and not before: one that has exactly the bytes it
   * may have is made. What the bound knows is asked in front of the texts, and what the columns take behind them.
   */
  private static void requireStop(final List<Column> columns, final int body, final long valueBytes,
      final long unknown) {
    // The words of the rows and of each column can end at a byte of their own.
    final long open = unknown + 3 + 2L * columns.size();
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records(columns, true))) {
      final RowPageEncoder encoder = RowPageEncoder.current();
      final MemorySegment slotted = page.getSlottedPage();
      assertNull(encoder.encode(slotted, 0, null, body, valueBytes), "a page of the size it may have");
      assertEquals(body, encoder.bodyBytes());
      assertEquals(RowPageEncoder.TOO_LARGE, encoder.encode(slotted, 0, null, body - 1 - open, 0));
      final int behindTheTexts = encoder.bodyBytes();
      assertTrue(behindTheTexts < body, "the words were written");
      assertEquals(RowPageEncoder.TOO_LARGE, encoder.encode(slotted, 0, null, body - 1 - open, valueBytes));
      if (valueBytes > open) { // else the rows alone are too large
        assertTrue(encoder.bodyBytes() < behindTheTexts, "the columns were described");
      }
    }
  }

  /** What the rows say of themselves is known in front of the texts, and is most of a page of records of no order. */
  @Example
  void aPageThatIsTooLargeForItsRowsIsGivenUpInFrontOfTheColumns() {
    final Random random = new Random(1);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 500; slot++) {
      records.add(new RowRecordFixture(slot, 30, new long[] {random.nextInt(10_000), -1, -1, -1, -1}, 0, 0, 0, 0, -1,
          1, RowRecordFixture.text("same")));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
      final RowPageEncoder encoder = RowPageEncoder.current();
      final MemorySegment slotted = page.getSlottedPage();
      assertNull(encoder.encode(slotted, 0));
      final int body = encoder.bodyBytes();
      assertEquals(RowPageEncoder.TOO_LARGE, encoder.encode(slotted, 0, null, 0, 1L << 40));
      final int inFrontOfTheColumns = encoder.bodyBytes();
      assertTrue(body > 2 * inFrontOfTheColumns && body > 500, "the rows are not most of the page");
      // One text of four letters, its two offsets of three bits, its descriptor and five ends of lanes.
      final int column = 4 + 1 + 5 + 5;
      assertEquals(RowPageEncoder.TOO_LARGE, encoder.encode(slotted, 0, null, (long) body - 1 - column, 0));
      assertEquals(inFrontOfTheColumns, encoder.bodyBytes());
    }
  }

  /** Rows and numbers are both known in front of the words, and only together they are too large. */
  @Example
  void aPageThatIsTooLargeForItsRowsAndValuesIsGivenUpInFrontOfTheWords() {
    final Random random = new Random(2);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 500; slot++) {
      records.add(new RowRecordFixture(slot, NUMBER, new long[] {random.nextInt(10_000), -1, -1, -1, -1}, 0, 0, 1, 1,
          -1, 1, RowRecordFixture.number(LONG, random.nextInt())));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
      final RowPageEncoder encoder = RowPageEncoder.current();
      final MemorySegment slotted = page.getSlottedPage();
      assertNull(encoder.encode(slotted, 0));
      final int body = encoder.bodyBytes();
      // The words of the rows and those of the numbers end at a byte of their own.
      assertEquals(RowPageEncoder.TOO_LARGE, encoder.encode(slotted, 0, null, (long) body - 1 - 2, 0));
      assertTrue(encoder.bodyBytes() < body / 2, "the words were written");
    }
  }

  /** A column is a path and a class. What the columns of a page take is the same if they are taken one after another. */
  @Property(tries = 300)
  void theColumnsOfNumbersDoNotDisturbEachOther(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int count = 1 + random.nextInt(1_024);
    // Four and four of these classes of one path start side by side in the table of the columns.
    final byte[] someClasses = {0, 36, 72, 108, 1, 37, 73, 109};
    final int onPaths = 1 + random.nextInt(31);
    final long[] numbers = new long[count];
    final int[] paths = new int[count];
    final byte[] classes = new byte[count];
    final Set<Integer> columns = new HashSet<>();
    for (int i = 0; i < count; i++) {
      paths[i] = 1 + random.nextInt(onPaths);
      classes[i] = someClasses[random.nextInt(someClasses.length)];
      numbers[i] = (random.nextLong() >> random.nextInt(64)) * 100;
      columns.add(paths[i] << 8 | classes[i]);
    }
    final RowSizeBound together = new RowSizeBound();
    together.addNumbers(numbers, paths, classes, count);
    final RowSizeBound oneByOne = new RowSizeBound();
    for (final int column : columns) {
      final int[] places = IntStream.range(0, count).filter(i -> (paths[i] << 8 | classes[i]) == column).toArray();
      final long[] ofColumn = Arrays.stream(places).mapToLong(i -> numbers[i]).toArray();
      final int[] path = new int[places.length];
      Arrays.fill(path, column >>> 8);
      final byte[] valueClass = new byte[places.length];
      Arrays.fill(valueClass, (byte) column);
      oneByOne.addNumbers(ofColumn, path, valueClass, places.length);
    }
    assertEquals(oneByOne.valueBytes(), together.valueBytes(), columns.size() + " columns");
  }

  /** A path of whose texts none is known adds nothing: the page may have no column for it. */
  @Example
  void noKnownTextAddsNothing() {
    final RowSizeBound bound = new RowSizeBound();
    bound.addSomeTexts(0, 0, 0);
    assertEquals(0, bound.valueBytes());
    bound.addSomeTexts(1, 100, 100);
    assertTrue(bound.valueBytes() >= 100);
  }

  /** A dictionary has the end of its last text as well as the start of each. */
  @Example
  void aPageThatIsTooLargeForItsDictionariesIsGivenUpInFrontOfTheTexts() {
    final int columns = 60;
    final List<Column> all = new ArrayList<>();
    for (int column = 0; column < columns; column++) {
      final List<String> texts = List.of("a".repeat(200) + column, "b".repeat(200) + column);
      all.add(Column.ofTexts(IntStream.range(0, 16).mapToObj(row -> texts.get(row & 1)).toList()));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records(all, true))) {
      final RowPageEncoder encoder = RowPageEncoder.current();
      assertNull(encoder.encode(page.getSlottedPage(), 0));
      final int body = encoder.bodyBytes();
      // The offsets of each dictionary end at a byte of their own, and so do the few words of the rows.
      assertEquals(RowPageEncoder.TOO_LARGE,
          encoder.encode(page.getSlottedPage(), 0, null, (long) body - 1 - columns - 8, 0));
    }
  }

  private static long sizeOf(final long value) {
    return value == (byte) value
        ? 1
        : value == (short) value
            ? 2
            : value == (int) value
                ? 4
                : 8;
  }

  /**
   * What the bound cannot know of a column of numbers: more than one byte of the smallest, because a page can have a
   * smaller one that the regions do not tell; up to a byte by which a divisor has to save more than it takes; and that
   * the words end at a byte.
   */
  private static long unknownOf(final long[] numbers) {
    return sizeOf(least(numbers)) - 1 + 2;
  }

  private static int bits(final long value) {
    return Long.SIZE - Long.numberOfLeadingZeros(value);
  }

  /**
   * Of a column that is alone on its page: where the text of each row starts, which only texts have that are in the rows;
   * that the choice between rows and dictionary takes the mean length for the longest one (FMT-278); and that lanes end at a
   * byte.
   */
  private static long unknownOf(final List<String> texts) {
    long all = 0;
    long kept = 0;
    int longest = 0;
    final HashSet<String> different = new HashSet<>();
    for (final String text : texts) {
      all += text.length();
      longest = Math.max(longest, text.length());
      kept += different.add(text)
          ? text.length()
          : 0;
    }
    final long values = texts.size();
    final long offsets = (different.size() + 1L) * Math.max(1, bits(kept)) + 7 >>> 3;
    final long meanWidth = Math.max(1, bits(all / values));
    final boolean inTheRows = different.size() == values
        || 8 * (5 + kept + offsets) + values * bits(different.size() - 1L) > 8 * (2 + all) + values * meanWidth;
    return inTheRows
        ? 3 + ((values + 1) * bits(all) + values * (bits(longest) - meanWidth) + 7 >>> 3)
        : 1;
  }

  private static long least(final long[] numbers) {
    long least = Long.MAX_VALUE;
    for (final long number : numbers) {
      least = Math.min(least, number);
    }
    return least;
  }

  @Provide
  Arbitrary<long[]> numbers() {
    final Arbitrary<Long> starts = Arbitraries.of(0L, -1L, 7L, -128L, 1_000L, 1L << 40, -(1L << 50));
    final Arbitrary<Long> steps = Arbitraries.of(1L, 1L, 2L, 100L, 3_600L, (1L << 27) - 1, 1L << 27, 1L << 30);
    final Arbitrary<Integer> ranges = Arbitraries.of(1, 2, 3, 256, 257, 100_000);
    return starts.flatMap(start -> steps.flatMap(step -> ranges.flatMap(range -> Arbitraries.integers()
        .between(0, range - 1).list().ofMinSize(1).ofMaxSize(300)
        .map(rows -> rows.stream().mapToLong(row -> start + step * row).toArray()))));
  }

  @Property(tries = 400)
  void theBoundKnowsAColumnOfNumbers(@ForAll("numbers") final long[] numbers) {
    requireNear(List.of(Column.ofNumbers(LONG, numbers)), unknownOf(numbers));
  }

  @Property(tries = 100)
  void theBoundAddsTheColumnsOfAllPaths(@ForAll("numbers") final long[] first, @ForAll("numbers") final long[] second) {
    final int rows = Math.min(first.length, second.length);
    final long[] one = Arrays.copyOf(first, rows);
    final long[] other = Arrays.copyOf(second, rows);
    requireNear(List.of(Column.ofNumbers(LONG, one), Column.ofNumbers(LONG, other)),
        unknownOf(one) + unknownOf(other));
  }

  /** One path can have numbers of two classes, and each has a column. */
  @Property(tries = 100)
  void theBoundKnowsTheClassesOfAPathAsColumns(@ForAll("numbers") final long[] numbers) {
    final long[] small = Arrays.stream(numbers).map(number -> number & 0xFFF).toArray();
    final RowSizeBound bound = new RowSizeBound();
    final int[] paths = new int[2 * small.length];
    final byte[] tags = new byte[2 * small.length];
    final long[] all = new long[2 * small.length];
    for (int i = 0; i < all.length; i++) {
      paths[i] = 1;
      tags[i] = (byte) (INTEGER + (i & 1));
      all[i] = (i & 1) == 0
          ? small[i >> 1]
          : small[i >> 1] + (1L << 40);
    }
    bound.addNumbers(all, paths, tags, all.length);
    final RowSizeBound one = new RowSizeBound();
    Arrays.fill(paths, 0, small.length, 1);
    Arrays.fill(tags, 0, small.length, (byte) LONG);
    one.addNumbers(small, paths, tags, small.length);
    // The distance from the smallest number counts, so both columns take the same; bits are rounded up once.
    assertTrue(Math.abs(bound.valueBytes() - 2 * one.valueBytes()) <= 1);
  }

  /** The class of a number is in the record behind a payload of any length. */
  @Property(tries = 100)
  void theBoundIsToldTheClassOfEachNumber(@ForAll("numbers") final long[] numbers) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < numbers.length; i++) {
      final int tag = (int) numbers[i] == numbers[i] && i % 2 == 0
          ? INTEGER
          : LONG;
      records.add(new RowRecordFixture(i, NUMBER, new long[] {5_000, -1, -1, -1, -1}, 0, 0, 1 + i % 3, 1 + i % 3, -1,
          1, RowRecordFixture.number(tag, numbers[i])));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
      for (int i = 0; i < numbers.length; i++) {
        assertEquals((int) numbers[i] == numbers[i] && i % 2 == 0
            ? INTEGER
            : LONG, page.getFusedObjectNamedNumberTagFromSlot(i), "number " + numbers[i]);
      }
    }
  }

  /** The bound may leave out numbers of a page with very many paths, and must not count one of them wrongly. */
  @Property(tries = 20)
  void theBoundIsNotAboveTheSizeOfAPageWithManyPaths(@ForAll @IntRange(min = 250, max = 510) final int paths) {
    final List<Column> columns = new ArrayList<>();
    for (int path = 0; path < paths; path++) {
      columns.add(Column.ofNumbers(LONG, new long[] {path * 1_000L, path}));
    }
    assertTrue(boundBytes(columns) <= bodyBytes(records(columns, true)));
  }

  @Provide
  Arbitrary<List<String>> texts() {
    final Arbitrary<Integer> lengths = Arbitraries.of(0, 1, 7, 8, 40, 300);
    final Arbitrary<Integer> words = Arbitraries.of(1, 2, 3, 40, 1_000_000);
    return lengths.flatMap(length -> words.flatMap(different -> Arbitraries.integers().between(0, different - 1).list()
        .ofMinSize(1).ofMaxSize(300).map(rows -> rows.stream().map(word -> word + "x".repeat(length)).toList())));
  }

  @Property(tries = 400)
  void theBoundKnowsAColumnOfTexts(@ForAll("texts") final List<String> texts) {
    requireNear(List.of(Column.ofTexts(texts)), unknownOf(texts));
  }

  /** A page with nothing but years as texts: each ends where the year of a time ends. */
  @Example
  void theBoundKnowsTextsThatAreAYear() {
    final List<String> texts = IntStream.range(1_800, 2_056).mapToObj(Integer::toString).toList();
    requireNear(List.of(Column.ofTexts(texts)), unknownOf(texts));
  }

  /** What has the length of a time, and the hyphen behind the year, is a text if it is none. */
  @Property(tries = 100)
  void theBoundKnowsTextsThatAreNearlyTimesAsTexts(
      @ForAll @Size(min = 1, max = 300) final List<@IntRange(min = 0, max = 9_999) Integer> years,
      @ForAll @From("nearTimes") final String behindYear) {
    final List<String> texts = years.stream().map(year -> String.format("%04d", year) + behindYear).toList();
    requireNear(List.of(Column.ofTexts(texts)), unknownOf(texts));
  }

  @Provide
  Arbitrary<String> nearTimes() {
    return Arbitraries.of("-02-30", "-13-01", "-1x-01", "-ABCDE", "-01-01T24:00:00", "-01-01 10:00:00Z",
        "-01-01T10:00:60Z", "-01-01T10:00:00.12xZ");
  }

  /** Paths of any number with numbers of some classes, so that some start at the same place of the table. */
  @Property(tries = 200)
  void theBoundCountsEachClassOfAPathOnce(
      @ForAll @Size(max = 256) final Set<@IntRange(min = 1) Integer> manyPaths,
      @ForAll @IntRange(min = 1, max = 32) final int classes) {
    final List<Integer> paths = manyPaths.stream().limit(256L / classes).toList();
    final int columns = paths.size() * classes;
    final int[] pathOfNumber = new int[2 * columns];
    final byte[] classOfNumber = new byte[2 * columns];
    for (int i = 0; i < 2 * columns; i++) {
      pathOfNumber[i] = paths.get(i % columns / classes);
      classOfNumber[i] = (byte) (i % classes);
    }
    REUSED.clear();
    REUSED.addNumbers(new long[2 * columns], pathOfNumber, classOfNumber, 2 * columns);
    assertEquals(3L * columns, REUSED.valueBytes(), "a descriptor and one byte of a number for each");
  }

  @Provide
  Arbitrary<List<String>> times() {
    final Arbitrary<LongFunction<String>> forms = Arbitraries.of(
        day -> LocalDate.ofEpochDay(day).toString(),
        second -> LocalDateTime.ofEpochSecond(second * 3_600, 0, ZoneOffset.UTC).format(SECONDS) + "Z",
        second -> LocalDateTime.ofEpochSecond(second * 3_600 + 7, 0, ZoneOffset.UTC).format(SECONDS),
        second -> LocalDateTime.ofEpochSecond(second, 0, ZoneOffset.UTC).format(SECONDS) + "Z",
        milli -> Instant.ofEpochMilli(milli * 1_000 + 7).atOffset(ZoneOffset.UTC).format(MILLIS) + "Z");
    return forms.flatMap(form -> Arbitraries.of(1, 2, 40, 20_000).flatMap(range -> Arbitraries.integers()
        .between(0, range - 1).list().ofMinSize(1).ofMaxSize(300)
        .map(rows -> rows.stream().map(row -> form.apply(19_000L + row)).toList())));
  }

  /** A time is a number on a row page: the regions have its text, and the bound knows the number. */
  @Property(tries = 400)
  void theBoundKnowsAColumnOfTimes(@ForAll("times") final List<String> times) {
    requireNear(List.of(Column.ofTexts(times)), Long.BYTES - 1 + 2);
  }

  /** Texts beside times are a column of their own, and a text that only looks like a time is one of them. */
  @Property(tries = 200)
  void theBoundOfTimesAmongTextsIsNotAboveTheSize(@ForAll("times") final List<String> times,
      @ForAll("texts") final List<String> texts, @ForAll("times") final List<String> others) {
    final List<String> mixed = new ArrayList<>(times);
    mixed.addAll(texts);
    mixed.addAll(others);
    mixed.add(NO_DAY);
    final List<Column> columns = List.of(Column.ofTexts(lastOf(mixed)));
    final long packed = boundBytes(columns);
    final long packedBody = bodyBytes(records(columns, true));
    assertTrue(packed <= packedBody, () -> packed + " of " + packedBody);
    // Texts of one length may be packed in fewer bytes than they have; a text of another length rules that out.
    mixed.add("of another length");
    final List<String> page = lastOf(mixed);
    final List<Column> plain = List.of(Column.ofTexts(page));
    final long body = bodyBytes(records(plain, true));
    final long bound = boundBytes(plain);
    assertTrue(bound <= body, () -> bound + " of " + body);
    // Each different text is there at least once, that of a day which no month has included, and a bit or more says
    // where it starts or ends.
    final List<String> different =
        new HashSet<>(page).stream().filter(text -> text.indexOf('-') < 0 || text.equals(NO_DAY)).toList();
    final long least = different.stream().mapToLong(String::length).sum() + different.size() / Byte.SIZE;
    assertTrue(bound >= least, () -> bound + " with " + least + " bytes of texts");
  }

  private static List<String> lastOf(final List<String> texts) {
    return List.copyOf(texts.subList(Math.max(0, texts.size() - 400), texts.size()));
  }

  /** A column that has a packed form, and what some of its texts do not tell: mostly its head, with the common parts. */
  private record Packable(List<String> texts, int unknown) {
  }

  /** All texts are different, so no form needs the places of a dictionary. */
  private static Packable packable(final Random random) {
    final int count = 40 + random.nextInt(260);
    final Set<String> texts = new LinkedHashSet<>();
    if (random.nextBoolean()) {
      final long least = random.nextLong() >> 2 + random.nextInt(50);
      final long step = random.nextInt(4) == 0
          ? 1L << 40 // no divisor of a column
          : 1 + random.nextInt(random.nextBoolean()
              ? 4
              : (1 << 26) - 1);
      final int range = count << random.nextInt(9);
      while (texts.size() < count) {
        texts.add(Long.toString(least + step * random.nextInt(range)));
      }
      // With other numbers the column can have a divisor of this step, which would save up to 47 bits of each.
      final int unknownOfWords = step == 1L << 40
          ? 6 * count
          : 0;
      return new Packable(List.copyOf(texts), 2 + Long.BYTES + Integer.BYTES + unknownOfWords);
    }
    final String[] alphabets = {"0123456789abcdef", "ACGT", "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"};
    final String alphabet = alphabets[random.nextInt(alphabets.length)];
    final int[] lengths = {8, 9, 32, 127, 128};
    final int length = lengths[random.nextInt(lengths.length)];
    final int middle = length > 30 && random.nextBoolean()
        ? 8 + random.nextInt(9)
        : 0;
    final int front = length > 30
        ? random.nextInt(7)
        : 0;
    while (texts.size() < count) {
      final StringBuilder text = new StringBuilder("/".repeat(front));
      while (text.length() < length - middle) {
        text.append(alphabet.charAt(random.nextInt(alphabet.length())));
      }
      texts.add(text.insert(length / 2, "=".repeat(middle)).toString());
    }
    return new Packable(List.copyOf(texts), 2 + 6 + 2 * 4 + front + middle);
  }

  private static RowSizeBound take(final RowSizeBound bound, final List<String> texts) {
    bound.clear();
    bound.startTexts();
    for (final String text : texts) {
      final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
      bound.takeText(MemorySegment.ofArray(bytes), 0, bytes.length);
    }
    return bound;
  }

  private static long some(final RowSizeBound bound, final List<String> texts) {
    take(bound, texts).addSomeTexts(texts.size(), texts.stream().mapToLong(String::length).sum(),
        texts.stream().mapToInt(String::length).max().orElseThrow());
    return bound.valueBytes();
  }

  /** A bound that is new has nothing from the pages before, and one that is not knows the same. */
  @Property(tries = 300)
  void theBoundKnowsAColumnThatIsPacked(@ForAll final long seed) {
    final Packable packable = packable(new Random(seed));
    final List<Column> columns = List.of(Column.ofTexts(packable.texts()));
    requireNear(columns, 1);
    final long all = packable.texts().stream().mapToLong(String::length).sum();
    final RowSizeBound fresh = take(new RowSizeBound(), packable.texts());
    fresh.addTexts(packable.texts().size(), all, packable.texts().size(), all,
        packable.texts().stream().mapToInt(String::length).max().orElseThrow());
    assertEquals(boundBytes(columns), fresh.bytes());
  }

  /** Of some texts of a column their words are known, but no head: other texts can make it shorter. */
  @Property(tries = 300)
  void theBoundOfSomeTextsKnowsTheirWords(@ForAll final long seed) {
    final Random random = new Random(seed);
    final Packable packable = packable(random);
    final List<String> texts = packable.texts();
    final List<Column> columns = List.of(Column.ofTexts(texts));
    final long columnBytes = bodyBytes(records(columns, true)) - bodyBytes(records(columns, false));
    final long known = some(REUSED, texts);
    assertTrue(known <= columnBytes, () -> known + " of " + columnBytes + " " + texts);
    assertTrue(columnBytes - known <= packable.unknown() + 1, () -> known + " of " + columnBytes + " " + texts);
    assertEquals(known, some(new RowSizeBound(), texts));
    final long part = some(REUSED, texts.subList(0, 1 + random.nextInt(texts.size())));
    assertTrue(part <= columnBytes, () -> part + " of a part of " + columnBytes + " " + texts);
  }

  /** One text alone is not packed, but the column of a known text can have a second one, and then both are. */
  @ParameterizedTest
  @ValueSource(ints = {8, 32, 128})
  void theBoundOfOneTextIsNotAboveAColumnOfTwo(final int length) {
    final String known = "AC".repeat(length / 2);
    final List<Column> columns = List.of(Column.ofTexts(List.of(known, "CA".repeat(length / 2))));
    final long columnBytes = bodyBytes(records(columns, true)) - bodyBytes(records(columns, false));
    final long bound = some(REUSED, List.of(known));
    assertTrue(bound <= columnBytes, () -> bound + " of " + columnBytes);
  }

  /** The range of these numbers is not below 2^63, so the column has no divisor and the bound counts with none. */
  @Test
  void theBoundOfSomeNumbersOfAllSizesIsThatOfWholeWords() {
    final List<String> texts = new ArrayList<>();
    for (long number = -(1L << 62) - (1L << 61); number <= 1L << 62; number += 1L << 57) {
      texts.add(Long.toString(number));
    }
    assertEquals(texts.size() * 8L, some(REUSED, texts));
  }

  /** Nobody has said how many texts a path has. More than a page can have are texts of a plain column. */
  @Test
  void aPathWithMoreTextsThanAPageHasIsNotPacked() {
    final List<String> texts = IntStream.range(0, 1_025).mapToObj(Integer::toString).toList();
    final long all = texts.stream().mapToLong(String::length).sum();
    final RowSizeBound bound = take(REUSED, texts);
    bound.addTexts(texts.size(), all, texts.size(), all, 4);
    assertTrue(bound.valueBytes() > all);
  }
}
