package io.sirix.page;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.GenerationMode;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314 and TXN-912: records of one page that are written again and again keep their values, and
 * the bytes they leave behind push no record out of line. A frame the page gives back is wiped, so
 * a read from it does not go unnoticed.
 */
@Verifies("TXN-314")
@Verifies("TXN-912")
class RecordPageHeapReuseTest {

  private static final String RESOURCE = "heap";

  /** All records of the document fit into its first page, and their values into half a frame. */
  private static final int RECORDS = 240;

  private static final int LONGEST_INLINE = 400;

  /**
   * One run of changes: every record of the run gets a text of about {@code length} characters.
   *
   * @param rounds how often the run is repeated, each time with other texts
   */
  record Run(int first, int count, int length, int rounds, End end) {
  }

  enum End {
    GO_ON, COMMIT, ROLLBACK
  }

  @Provide
  Arbitrary<Run> runs() {
    // Texts that stay in the page, and some whose record is too long for it.
    final Arbitrary<Integer> lengths =
        Arbitraries.frequencyOf(Tuple.of(6, Arbitraries.integers().between(1, LONGEST_INLINE)),
            Tuple.of(1, Arbitraries.integers().between(1_100, 1_500)));
    final Arbitrary<End> ends =
        Arbitraries.frequency(Tuple.of(4, End.GO_ON), Tuple.of(3, End.COMMIT), Tuple.of(1, End.ROLLBACK));
    return Combinators.combine(Arbitraries.integers().between(0, RECORDS - 1),
        Arbitraries.integers().between(1, RECORDS), lengths, Arbitraries.integers().between(1, 12), ends).as(Run::new);
  }

  @Property(tries = 60)
  void jsonTextsKeepTheirValuesAndTheirPlace(@ForAll final VersioningType versioning, @ForAll final boolean deweyIds,
      @ForAll final long seed, @ForAll @Size(min = 1, max = 8) final List<@From("runs") Run> runs) throws IOException {
    checkJson(versioning, deweyIds, seed, runs);
  }

  private static void checkJson(final VersioningType versioning, final boolean deweyIds, final long seed,
      final List<Run> runs) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-heap-");
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try {
      final Path database = directory.resolve("json");
      Databases.createJsonDatabase(new DatabaseConfiguration(database));
      final List<Map<Long, String>> revisions = new ArrayList<>();
      try (final var db = Databases.openJsonDatabase(database)) {
        db.createResource(configuration(versioning, deweyIds));
        try (final var session = db.beginResourceSession(RESOURCE); final JsonNodeTrx wtx = session.beginNodeTrx()) {
          final Map<Long, String> model = new LinkedHashMap<>();
          final long array = wtx.insertArrayAsFirstChild().getNodeKey();
          for (int i = 0; i < RECORDS; i++) {
            wtx.moveTo(array);
            if (i % 2 == 0) {
              wtx.insertStringValueAsFirstChild("s" + i);
            } else {
              wtx.insertObjectAsFirstChild();
              wtx.insertObjectRecordAsFirstChild("k", new StringValue("s" + i));
            }
            model.put(wtx.getNodeKey(), "s" + i);
          }
          wtx.commit();
          revisions.add(new LinkedHashMap<>(model));
          replay(runs, seed, model, revisions, new Texts() {
            @Override
            public void set(final long key, final String text) {
              assertTrue(wtx.moveTo(key));
              wtx.setStringValue(text);
            }

            @Override
            public String get(final long key) {
              assertTrue(wtx.moveTo(key));
              return wtx.getValue();
            }

            @Override
            public void commit() {
              wtx.commit();
            }

            @Override
            public void rollback() {
              wtx.rollback();
            }
          });
        }
      }
      Databases.clearGlobalCaches();
      try (final var db = Databases.openJsonDatabase(database); final var session = db.beginResourceSession(RESOURCE)) {
        assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
        for (int revision = 1; revision <= revisions.size(); revision++) {
          try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
            for (final Map.Entry<Long, String> text : revisions.get(revision - 1).entrySet()) {
              assertTrue(rtx.moveTo(text.getKey()));
              assertEquals(text.getValue(), rtx.getValue(), "record " + text.getKey() + " of revision " + revision);
            }
          }
        }
      }
      assertOnlyLongTextsOutOfLine(database, versioning, revisions.getLast());
    } finally {
      release(directory);
    }
  }

  @Property(tries = 60)
  void xmlTextsKeepTheirValuesAndTheirPlace(@ForAll final VersioningType versioning, @ForAll final boolean deweyIds,
      @ForAll final long seed, @ForAll @Size(min = 1, max = 8) final List<@From("runs") Run> runs) throws IOException {
    checkXml(versioning, deweyIds, seed, runs);
  }

  private static void checkXml(final VersioningType versioning, final boolean deweyIds, final long seed,
      final List<Run> runs) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-heap-");
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try {
      final Path database = directory.resolve("xml");
      Databases.createXmlDatabase(new DatabaseConfiguration(database));
      final List<Map<Long, String>> revisions = new ArrayList<>();
      try (final var db = Databases.openXmlDatabase(database)) {
        db.createResource(configuration(versioning, deweyIds));
        try (final var session = db.beginResourceSession(RESOURCE); final XmlNodeTrx wtx = session.beginNodeTrx()) {
          final Map<Long, String> model = new LinkedHashMap<>();
          final long root = wtx.insertElementAsFirstChild(new QNm("root")).getNodeKey();
          for (int i = 0; i < RECORDS; i++) {
            wtx.moveTo(root);
            wtx.insertElementAsFirstChild(new QNm("e"));
            if (i % 2 == 0) {
              wtx.insertTextAsFirstChild("s" + i);
            } else {
              wtx.insertAttribute(new QNm("a"), "s" + i);
            }
            model.put(wtx.getNodeKey(), "s" + i);
          }
          wtx.commit();
          revisions.add(new LinkedHashMap<>(model));
          replay(runs, seed, model, revisions, new Texts() {
            @Override
            public void set(final long key, final String text) {
              assertTrue(wtx.moveTo(key));
              wtx.setValue(text);
            }

            @Override
            public String get(final long key) {
              assertTrue(wtx.moveTo(key));
              return wtx.getValue();
            }

            @Override
            public void commit() {
              wtx.commit();
            }

            @Override
            public void rollback() {
              wtx.rollback();
            }
          });
        }
      }
      Databases.clearGlobalCaches();
      try (final var db = Databases.openXmlDatabase(database); final var session = db.beginResourceSession(RESOURCE)) {
        assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
        for (int revision = 1; revision <= revisions.size(); revision++) {
          try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
            for (final Map.Entry<Long, String> text : revisions.get(revision - 1).entrySet()) {
              assertTrue(rtx.moveTo(text.getKey()));
              assertEquals(text.getValue(), rtx.getValue(), "record " + text.getKey() + " of revision " + revision);
            }
          }
        }
      }
      assertOnlyLongTextsOutOfLine(database, versioning, revisions.getLast());
    } finally {
      release(directory);
    }
  }

  /** 240 texts of 400 characters written twelve times are four times what the largest frame holds. */
  @Property(generation = GenerationMode.EXHAUSTIVE)
  void aPageWhoseTextsAreAllWrittenAgainKeepsThemInPlace(@ForAll final VersioningType versioning,
      @ForAll final boolean deweyIds) throws IOException {
    final List<Run> runs = List.of(new Run(0, RECORDS, LONGEST_INLINE, 12, End.COMMIT));
    checkJson(versioning, deweyIds, 1, runs);
    checkXml(versioning, deweyIds, 1, runs);
  }

  /**
   * An update changes the record and then the hashes of its ancestors, each of which is copied into
   * the page first, and goes on with the node it holds. No copy may move the records meanwhile, also
   * when the largest frame is full of replaced records.
   */
  @Property(generation = GenerationMode.EXHAUSTIVE)
  void aNodeTheWriterHoldsKeepsItsValuesWhileOthersAreCopiedIntoAFullPage(@ForAll final boolean deweyIds)
      throws IOException {
    final Path directory = Files.createTempDirectory("sirix-heap-");
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try {
      final Path database = directory.resolve("json");
      Databases.createJsonDatabase(new DatabaseConfiguration(database));
      try (final var db = Databases.openJsonDatabase(database)) {
        db.createResource(configuration(VersioningType.DIFFERENTIAL, deweyIds));
        try (final var session = db.beginResourceSession(RESOURCE)) {
          final List<Long> texts = new ArrayList<>();
          final List<Long> objects = new ArrayList<>();
          try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
            final long array = wtx.insertArrayAsFirstChild().getNodeKey();
            for (int i = 0; i < RECORDS; i++) {
              wtx.moveTo(array);
              objects.add(wtx.insertObjectAsFirstChild().getNodeKey());
              texts.add(wtx.insertObjectRecordAsFirstChild("k", new StringValue("s" + i)).getNodeKey());
            }
            wtx.commit();
          }
          try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
            final StorageEngineWriter writer = wtx.getStorageEngineWriter();
            wtx.moveTo(texts.getFirst());
            wtx.setStringValue("held");
            final KeyValueLeafPage page = writer.getModifiedPageForRead(0, IndexType.DOCUMENT, -1);
            wtx.moveTo(texts.get(1));
            for (int i = 0; i < 2_000; i++) {
              wtx.setStringValue(String.valueOf((char) ('a' + i % 2)).repeat(LONGEST_INLINE));
            }
            assertEquals(256 * 1024, page.getSlottedPage().byteSize(), "the page has its largest frame");

            final ObjectNamedStringNode held =
                writer.prepareRecordForModification(texts.getFirst(), IndexType.DOCUMENT, -1);
            final long frame = page.getSlottedPage().address();
            for (final long object : objects) {
              writer.prepareRecordForModification(object, IndexType.DOCUMENT, -1);
              assertEquals("held", held.getValue());
              assertEquals(objects.getFirst(), held.getParentKey());
            }
            assertEquals(frame, page.getSlottedPage().address(), "the records moved under the node the writer holds");
            wtx.commit();
          }
          for (int i = 0; i < RECORDS; i++) {
            try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
              assertTrue(rtx.moveTo(objects.get(i)));
              assertTrue(rtx.moveToFirstChild());
              assertEquals(texts.get(i), rtx.getNodeKey());
              assertEquals(i == 0
                  ? "held"
                  : i == 1
                      ? "b".repeat(LONGEST_INLINE)
                      : "s" + i,
                  rtx.getValue());
            }
          }
        }
      }
    } finally {
      release(directory);
    }
  }

  private interface Texts {
    void set(long key, String text);

    String get(long key);

    void commit();

    void rollback();
  }

  private static void replay(final List<Run> runs, final long seed, final Map<Long, String> model,
      final List<Map<Long, String>> revisions, final Texts texts) {
    final Random random = new Random(seed);
    final List<Long> keys = List.copyOf(model.keySet());
    for (final Run run : runs) {
      for (int round = 0; round < run.rounds; round++) {
        for (int i = 0; i < run.count; i++) {
          final long key = keys.get((run.first + i) % keys.size());
          final String text = text(random, Math.max(1, run.length - random.nextInt(20)));
          texts.set(key, text);
          model.put(key, text);
        }
      }
      for (final Map.Entry<Long, String> text : model.entrySet()) {
        assertEquals(text.getValue(), texts.get(text.getKey()), () -> "record " + text.getKey() + " after " + run);
      }
      switch (run.end) {
        case GO_ON -> {
          // The next run writes to the same transaction.
        }
        case COMMIT -> {
          texts.commit();
          revisions.add(new LinkedHashMap<>(model));
        }
        case ROLLBACK -> {
          texts.rollback();
          model.putAll(revisions.getLast());
        }
      }
    }
    texts.commit();
    revisions.add(new LinkedHashMap<>(model));
  }

  private static String text(final Random random, final int length) {
    final char[] text = new char[length];
    for (int i = 0; i < length; i++) {
      text[i] = (char) ('0' + random.nextInt(75));
    }
    return new String(text);
  }

  /**
   * The page of the last commit names one overflow page for each long text and none for a short one.
   * The long ones are counted where the page is stored whole; the other versioning types store the
   * same page in parts.
   */
  private static void assertOnlyLongTextsOutOfLine(final Path database, final VersioningType versioning,
      final Map<Long, String> last) throws IOException {
    final long longTexts = last.values().stream().filter(text -> text.length() > LONGEST_INLINE).count();
    if (versioning != VersioningType.FULL && longTexts > 0) {
      return;
    }
    final StoredPageCensus census =
        StoredPageCensus.of(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE));
    final StoredPageCensus.StoredPage page =
        census.pages()
              .stream()
              .filter(stored -> stored.kind == PageKind.KEYVALUELEAFPAGE && stored.index == IndexType.DOCUMENT
                  && stored.pageKey == 0 && stored.isLive())
              .reduce((former, later) -> later)
              .orElseThrow();
    assertEquals(longTexts, page.overflowRecords);
  }

  private static ResourceConfiguration configuration(final VersioningType versioning, final boolean deweyIds) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(versioning)
                                .useDeweyIDs(deweyIds)
                                .buildPathSummary(true)
                                .build();
  }

  private static void release(final Path directory) {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
    Databases.clearGlobalCaches();
    SirixFiles.recursiveRemove(directory);
  }
}
