/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.LeakDetectionExtension;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-227: a record-page fragment loaded through a chain entry must be the page the entry stands
 * for: the revision the entry names, and the record page and index type of the newest fragment. Any
 * other page is refused with the corruption error, on every path that follows a chain.
 *
 * <p>
 * Revision 1 loads a small document and revisions 2 to 5 change one value each, so the record page
 * of revision 5 is reconstructed from its own fragment and from older ones that only its chain
 * names. The damage rewrites one of the three identity fields that the page stored by revision 3
 * holds. No checksum covers that page on this path: the chain entry carries none.
 * </p>
 */
@Verifies("FMT-227")
@ExtendWith(LeakDetectionExtension.class)
final class RecordPageFragmentRevisionCheckTest {

  private static final String RESOURCE = "resource";

  private static final int OBJECTS = 24;

  /**
   * The revision whose fragment is damaged: older than the revision read and named only by a chain.
   * With a window of 3, every versioning type with chains reaches the page of revision 3 when it
   * reads revision 5: it is the last full page (DIFFERENTIAL, INCREMENTAL) or inside the window
   * (SLIDING_SNAPSHOT).
   */
  private static final int DAMAGED_REVISION = 3;

  private static final int READ_REVISION = 5;

  /** A revision the damaged fragment claims instead; no fragment of this test was written by it. */
  private static final int CLAIMED_REVISION = 77;

  /** The document of this test has one record page, page 0. */
  private static final int CLAIMED_RECORD_PAGE = 1;

  private static final int NUMBER_COLUMN = RegionTable.maskOf(RegionTable.KIND_NUMBER);

  /** What the damaged fragment is instead of the document page 0 of {@link #DAMAGED_REVISION}. */
  enum Damage {
    REVISION("DOCUMENT record page 0 of revision " + CLAIMED_REVISION), RECORD_PAGE(
        "DOCUMENT record page " + CLAIMED_RECORD_PAGE + " of revision " + DAMAGED_REVISION), INDEX_TYPE(
            "RECORD_TO_REVISIONS record page 0 of revision " + DAMAGED_REVISION);

    private final String claim;

    Damage(final String claim) {
      this.claim = claim;
    }
  }

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> versioningAndDamage() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      if (versioning != VersioningType.FULL) {
        for (final Damage damage : Damage.values()) {
          arguments.add(Arguments.of(versioning, damage));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anIntactChainStillReads(final VersioningType versioning) throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    final String expected = createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, true);
    Databases.clearGlobalCaches();

    assertEquals(expected, read(databasePath, READ_REVISION));

    // The other two paths that follow a chain, so that their refusals below mean something.
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        NodeStorageEngineReader reader = readerOf(session)) {
      final NodeStorageEngineReader.PageFragmentsResult owned = reader.getOwnedPageFragments(documentPage(reader));
      try {
        assertTrue(owned.pages().size() > 1, "the page of this test has a chain");
      } finally {
        owned.pages().forEach(page -> ((KeyValueLeafPage) page).close());
      }
      final RegionsOnlyPage[] columns = reader.getRecordPageFragmentRegions(documentKey(), NUMBER_COLUMN);
      assertNotNull(columns, "the fragments of this test hand out their columns");
      for (final RegionsOnlyPage fragment : columns) {
        fragment.close();
      }
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherPageIsRefusedWhenReadFromTheFile(final VersioningType versioning, final Damage damage)
      throws IOException {
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      final Path databasePath = temporaryDirectory.resolve("database-" + storage);
      createRevisions(databasePath, versioning, storage, true);
      Databases.clearGlobalCaches();
      final long damagedKey = damage(databasePath, damage);
      final long sizeBefore = Files.size(dataFile(databasePath));

      assertRefuses(damage, damagedKey, () -> read(databasePath, READ_REVISION));

      // Refusing is a read: nothing is repaired, rewritten or truncated.
      assertEquals(sizeBefore, Files.size(dataFile(databasePath)));
      // The refusal is repeatable: no partly reconstructed page was cached by the first attempt.
      assertRefuses(damage, damagedKey, () -> read(databasePath, READ_REVISION));
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherPageIsRefusedWhenAnsweredByTheCache(final VersioningType versioning, final Damage damage)
      throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    // Without checksum verification the damaged page enters the fragment cache as the newest fragment
    // of its own revision; the chain of the later revision then finds it there.
    createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, false);
    Databases.clearGlobalCaches();
    final long damagedKey = damage(databasePath, damage);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        NodeStorageEngineReader reader = readerOf(session)) {
      final var fragmentCache = reader.getBufferManager().getRecordPageFragmentCache();
      final PageReference damaged = new PageReference().setKey(damagedKey)
                                                       .setDatabaseId(reader.getDatabaseId())
                                                       .setResourceId(reader.getResourceId());
      final KeyValueLeafPage cached = (KeyValueLeafPage) reader.getReader().read(damaged, session.getResourceConfig());
      fragmentCache.put(damaged, cached);

      assertRefuses(damage, damagedKey, () -> serialize(session, READ_REVISION));

      // Every fragment the refused load had pinned is released, the damaged one included.
      assertEquals(0, cached.getGuardCount());
      fragmentCache.asMap()
                   .values()
                   .forEach(
                       page -> assertEquals(0, page.getGuardCount(), "fragment of revision " + page.getRevision()));
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherPageIsRefusedWhenTheWriterReadsItsOwnPage(final VersioningType versioning,
      final Damage damage) throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, true);
    Databases.clearGlobalCaches();
    final long damagedKey = damage(databasePath, damage);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        NodeStorageEngineReader reader = readerOf(session)) {
      final PageReference reference = documentPage(reader);
      assertRefuses(damage, damagedKey, () -> reader.getOwnedPageFragments(reference));
    }
  }

  /** An open write transaction reads the chain of a page it flushed itself fragment by fragment. */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherPageIsRefusedInAnOpenWriteTransaction(final VersioningType versioning,
      final Damage damage) throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, true);
    Databases.clearGlobalCaches();

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      final var reader = (NodeStorageEngineReader) ((NodeStorageEngineWriter) wtx.getStorageEngineWriter()).delegate();
      final PageReference reference = documentPage(reader);
      final var intact = reader.getOwnedPageFragments(reference);
      assertTrue(intact.pages().size() > 1);
      intact.pages().forEach(page -> ((KeyValueLeafPage) page).close());

      final long damagedKey = damage(databasePath, damage);
      assertRefuses(damage, damagedKey, () -> reader.getOwnedPageFragments(reference));
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aWriteOnTopOfAForeignFragmentIsRefusedAndLeavesTheHeadAlone(final VersioningType versioning, final Damage damage)
      throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, true);
    Databases.clearGlobalCaches();
    final long damagedKey = damage(databasePath, damage);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertRefuses(damage, damagedKey, () -> {
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          changeNumber(wtx, 7, 7_000);
          wtx.commit();
        }
      });
      assertEquals(READ_REVISION, session.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void theColumnsOfAForeignFragmentAreNotHandedOut(final VersioningType versioning, final Damage damage)
      throws IOException {
    // With checksum verification the columns come from the whole page image, without it from a bounded
    // read of the page: two decoders.
    for (final boolean verifyChecksums : new boolean[] {true, false}) {
      final Path databasePath = temporaryDirectory.resolve("database-" + verifyChecksums);
      createRevisions(databasePath, versioning, StorageType.FILE_CHANNEL, verifyChecksums);
      Databases.clearGlobalCaches();
      final long damagedKey = damage(databasePath, damage);

      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          NodeStorageEngineReader reader = readerOf(session)) {
        if (damage == Damage.INDEX_TYPE) {
          // "No columns" sends the caller to the records, and that read refuses the chain.
          assertNull(reader.getRecordPageFragmentRegions(documentKey(), NUMBER_COLUMN));
          assertRefuses(damage, damagedKey, () -> serialize(session, READ_REVISION));
        } else {
          assertRefuses(damage, damagedKey, () -> reader.getRecordPageFragmentRegions(documentKey(), NUMBER_COLUMN));
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("versioningAndDamage")
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherPageIsRefusedInAnXmlResource(final VersioningType versioning, final Damage damage)
      throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    final String expected = createXmlRevisions(databasePath, versioning);
    Databases.clearGlobalCaches();
    assertEquals(expected, readXml(databasePath));
    Databases.clearGlobalCaches();
    final long damagedKey = damage(databasePath, damage);

    assertRefuses(damage, damagedKey, () -> readXml(databasePath));
  }

  private static void assertRefuses(final Damage damage, final long damagedKey, final Executable read) {
    final SirixCorruptionException refusal = assertThrows(SirixCorruptionException.class, read);
    assertEquals(damagedKey, refusal.getPageKey());
    final String message = refusal.getMessage();
    assertTrue(message.contains("holds " + damage.claim), message);
    assertTrue(message.contains("names DOCUMENT record page 0 of revision " + DAMAGED_REVISION), message);
  }

  private static NodeStorageEngineReader readerOf(final JsonResourceSession session) {
    return (NodeStorageEngineReader) session.beginStorageEngineReader(READ_REVISION);
  }

  private static IndexLogKey documentKey() {
    return new IndexLogKey(IndexType.DOCUMENT, 0, 0, READ_REVISION);
  }

  private static PageReference documentPage(final NodeStorageEngineReader reader) {
    final RevisionRootPage root = reader.getActualRevisionRootPage();
    return reader.getReferenceToLeafOfSubtree(root.getIndirectDocumentIndexPageReference(), 0, -1, IndexType.DOCUMENT,
        root);
  }

  /** Create revisions 1 to {@link #READ_REVISION} and answer the content of the last one. */
  private static String createRevisions(final Path databasePath, final VersioningType versioning,
      final StorageType storage, final boolean verifyChecksums) {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      // An empty pipeline keeps the stored image equal to the page image, so the test can find the
      // revision a stored record page holds.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .buildPathSummary(false)
                                                   .storageType(storage)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .verifyChecksumsOnRead(verifyChecksums)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final StringBuilder json = new StringBuilder("[");
        for (int i = 0; i < OBJECTS; i++) {
          json.append(i == 0
              ? ""
              : ",").append("{\"p\":").append(i).append('}');
        }
        json.append(']');
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
          wtx.commit();
          for (int revision = 2; revision <= READ_REVISION; revision++) {
            changeNumber(wtx, revision, 1_000 + revision);
            wtx.commit();
          }
        }
        assertEquals(READ_REVISION, session.getMostRecentRevisionNumber());
        return serialize(session, READ_REVISION);
      }
    }
  }

  private static void changeNumber(final JsonNodeTrx wtx, final int object, final int value) {
    wtx.moveToDocumentRoot();
    assertTrue(wtx.moveToFirstChild());
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < object; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
    assertTrue(wtx.moveToFirstChild());
    // A field and its number may be one record or two.
    if (!wtx.isNumberValue()) {
      assertTrue(wtx.moveToFirstChild());
    }
    wtx.setNumberValue(value);
  }

  /** The XML twin of {@link #createRevisions}: one text changes per revision. */
  private static String createXmlRevisions(final Path databasePath, final VersioningType versioning) {
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .buildPathSummary(false)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        final StringBuilder xml = new StringBuilder("<r>");
        for (int i = 0; i < OBJECTS; i++) {
          xml.append("<p>").append(i).append("</p>");
        }
        xml.append("</r>");
        try (XmlNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml.toString()), XmlNodeTrx.Commit.No);
          wtx.commit();
          for (int revision = 2; revision <= READ_REVISION; revision++) {
            wtx.moveToDocumentRoot();
            assertTrue(wtx.moveToFirstChild());
            assertTrue(wtx.moveToFirstChild());
            for (int i = 0; i < revision; i++) {
              assertTrue(wtx.moveToRightSibling());
            }
            assertTrue(wtx.moveToFirstChild());
            wtx.setValue("changed in " + revision);
            wtx.commit();
          }
        }
        assertEquals(READ_REVISION, session.getMostRecentRevisionNumber());
        return serializeXml(session);
      }
    }
  }

  private static String readXml(final Path databasePath) {
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath);
        XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      return serializeXml(session);
    }
  }

  private static String serializeXml(final XmlResourceSession session) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, READ_REVISION).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String read(final Path databasePath, final int revision) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return serialize(session, revision);
    }
  }

  private static String serialize(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out, revision).build().call();
    return out.toString();
  }

  private static Path dataFile(final Path databasePath) {
    return databasePath.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
  }

  /**
   * Rewrite one identity field of the document record page written by {@link #DAMAGED_REVISION}.
   *
   * <p>
   * A record-page image starts with the page kind, the encoding version, the flags, the record page
   * key as a stop-bit number, the revision as a little-endian 32-bit number and the index type
   * (FMT-201).
   * </p>
   *
   * @return the key of the damaged fragment: the offset of its frame in the data file
   */
  private static long damage(final Path databasePath, final Damage damage) throws IOException {
    final Path dataFile = dataFile(databasePath);
    final byte[] file = Files.readAllBytes(dataFile);
    final ByteBuffer frames = ByteBuffer.wrap(file).order(ByteOrder.nativeOrder());
    final ByteBuffer images = ByteBuffer.wrap(file).order(ByteOrder.LITTLE_ENDIAN);
    long damagedKey = -1;
    long position = IOStorage.DATA_REGION_START;
    while (position + Integer.BYTES <= file.length) {
      final int length = frames.getInt((int) position);
      if (length <= 0 || position + Integer.BYTES + length > file.length) {
        // Alignment padding or the preallocated tail.
        position += 8;
        continue;
      }
      final int image = (int) position + Integer.BYTES;
      if (file[image] == PageKind.KEYVALUELEAFPAGE.getID()) {
        int field = image + 3;
        while ((file[field] & 0x80) != 0) {
          field++;
        }
        field++;
        final int revision = images.getInt(field);
        if (revision == DAMAGED_REVISION && file[field + Integer.BYTES] == IndexType.DOCUMENT.getID()) {
          assertEquals(-1, damagedKey, "one document record page per revision in this test");
          damagedKey = position;
          final ByteBuffer claimed;
          final int claimedAt;
          switch (damage) {
            case REVISION -> {
              claimed = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
              claimed.putInt(0, CLAIMED_REVISION);
              claimedAt = field;
            }
            case RECORD_PAGE -> {
              assertEquals(0, file[field - 1], "the document of this test has one record page");
              claimed = ByteBuffer.wrap(new byte[] {CLAIMED_RECORD_PAGE});
              claimedAt = field - 1;
            }
            case INDEX_TYPE -> {
              claimed = ByteBuffer.wrap(new byte[] {IndexType.RECORD_TO_REVISIONS.getID()});
              claimedAt = field + Integer.BYTES;
            }
            default -> throw new AssertionError(damage);
          }
          try (FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.WRITE)) {
            channel.write(claimed, claimedAt);
            channel.force(true);
          }
        }
      }
      position = (position + Integer.BYTES + length + 7) & ~7L;
    }
    assertTrue(damagedKey >= 0, "revision " + DAMAGED_REVISION + " wrote a document record page");
    return damagedKey;
  }
}
