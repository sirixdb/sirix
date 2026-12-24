/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.page.PageKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-227: a record-page fragment loaded through a chain entry must hold the revision the entry
 * names; a page of another revision is refused with the corruption error.
 *
 * <p>
 * Revision 1 loads a small document and revisions 2 to 5 change one value each, so the record page
 * of revision 5 is reconstructed from its own fragment and from older ones that only its chain
 * names. The damage rewrites the revision that the page stored by revision 3 holds. No checksum
 * covers that page on this path: the chain entry carries none.
 * </p>
 */
@Verifies("FMT-227")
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

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anIntactChainStillReads(final VersioningType versioning) {
    final Path databasePath = temporaryDirectory.resolve("database");
    final String expected = createRevisions(databasePath, versioning, true);
    Databases.clearGlobalCaches();

    assertEquals(expected, read(databasePath, READ_REVISION));
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherRevisionIsRefusedWhenReadFromTheFile(final VersioningType versioning)
      throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    createRevisions(databasePath, versioning, true);
    Databases.clearGlobalCaches();
    final long damagedKey = claimAnotherRevision(databasePath);
    final long sizeBefore = Files.size(dataFile(databasePath));

    final SirixCorruptionException refusal =
        assertThrows(SirixCorruptionException.class, () -> read(databasePath, READ_REVISION));

    assertEquals(damagedKey, refusal.getPageKey());
    assertNamesBothRevisions(refusal);
    // Refusing is a read: nothing is repaired, rewritten or truncated.
    assertEquals(sizeBefore, Files.size(dataFile(databasePath)));
    // The refusal is repeatable: no partly reconstructed page was cached by the first attempt.
    final SirixCorruptionException again =
        assertThrows(SirixCorruptionException.class, () -> read(databasePath, READ_REVISION));
    assertEquals(damagedKey, again.getPageKey());
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anOlderFragmentOfAnotherRevisionIsRefusedWhenAnsweredByTheCache(final VersioningType versioning)
      throws IOException {
    final Path databasePath = temporaryDirectory.resolve("database");
    // Without checksum verification the damaged page enters the fragment cache as the newest fragment
    // of its own revision; the chain of the later revision then finds it there.
    createRevisions(databasePath, versioning, false);
    Databases.clearGlobalCaches();
    final long damagedKey = claimAnotherRevision(databasePath);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      // The revision that wrote the damaged fragment reads it by key, without a chain entry.
      serialize(session, DAMAGED_REVISION);

      final SirixCorruptionException refusal =
          assertThrows(SirixCorruptionException.class, () -> serialize(session, READ_REVISION));

      assertEquals(damagedKey, refusal.getPageKey());
      assertNamesBothRevisions(refusal);
    }
  }

  private static void assertNamesBothRevisions(final SirixCorruptionException refusal) {
    final String message = refusal.getMessage();
    assertTrue(message.contains("revision " + CLAIMED_REVISION), message);
    assertTrue(message.contains("revision " + DAMAGED_REVISION), message);
  }

  /** Create revisions 1 to {@link #READ_REVISION} and answer the content of the last one. */
  private static String createRevisions(final Path databasePath, final VersioningType versioning,
      final boolean verifyChecksums) {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      // An empty pipeline keeps the stored image equal to the page image, so the test can find the
      // revision a stored record page holds.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .buildPathSummary(false)
                                                   .storageType(StorageType.FILE_CHANNEL)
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
            wtx.moveToDocumentRoot();
            assertTrue(wtx.moveToFirstChild());
            assertTrue(wtx.moveToFirstChild());
            for (int i = 0; i < revision; i++) {
              assertTrue(wtx.moveToRightSibling());
            }
            assertTrue(wtx.moveToFirstChild());
            // A field and its number may be one record or two.
            if (!wtx.isNumberValue()) {
              assertTrue(wtx.moveToFirstChild());
            }
            wtx.setNumberValue(1_000 + revision);
            wtx.commit();
          }
        }
        assertEquals(READ_REVISION, session.getMostRecentRevisionNumber());
        return serialize(session, READ_REVISION);
      }
    }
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
   * Rewrite the revision that the document record page written by {@link #DAMAGED_REVISION} holds.
   *
   * <p>
   * A record-page image starts with the page kind, the encoding version, the flags, the record page
   * key as a stop-bit number, the revision as a little-endian 32-bit number and the index type
   * (FMT-201).
   * </p>
   *
   * @return the key of the damaged fragment: the offset of its frame in the data file
   */
  private static long claimAnotherRevision(final Path databasePath) throws IOException {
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
          final ByteBuffer claimed = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
          claimed.putInt(0, CLAIMED_REVISION);
          try (FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.WRITE)) {
            channel.write(claimed, field);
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
