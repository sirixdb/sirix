/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.backup.BackupManager;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.StoreFeatures;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-403: one fixture for each compatibility rule, on a store that is checked in as bytes
 * ({@code /format/compat-1-0-store.zip}, described by {@code compat-1-0-store.txt}).
 *
 * <ul>
 * <li>An older store on a newer reader: the checked-in store, unchanged.</li>
 * <li>A newer store without a feature bit a 1.0 engine does not know: the same store with beacons
 * that carry an optional entry this reader does not know, and settings with an {@code extensions}
 * object.</li>
 * <li>A newer store with an unknown bit: the same store with one bit in each feature word in
 * turn.</li>
 * </ul>
 *
 * <p>
 * The beacons and the settings change are written by hand from FMT-107, FMT-205 and CONF-102, not
 * by the encoder under test. {@link #writeFixture()} is how the archive was produced; it runs only
 * on request.
 * </p>
 */
@DisplayName("Compatibility rules of the 1.0 format, as fixtures")
final class FormatCompatibilityFixtureTest {

  private static final String ARCHIVE = "/format/compat-1-0-store.zip";

  /** The SHA-256 of the archive, as {@code compat-1-0-store.txt} records it. */
  private static final String ARCHIVE_SHA_256 = "3953bea2fc5fd61de6c677ff904502f4839c2cb1b87325b7a3d62ce2c014dd9f";

  private static final String RESOURCE = "fixture";

  /** FMT-103: the two beacon slots and the start of the page data. */
  private static final long PRIMARY_BEACON = 4096L;
  private static final long SECONDARY_BEACON = 8192L;
  private static final int BEACON_SLOT_BYTES = 4096;
  private static final int DATA_REGION_START = 12_288;

  /** FMT-106: the revision-record ring occupies the last 768 bytes of each beacon slot. */
  private static final int TAIL_LOG_BYTES = 768;

  /** The committed revisions of the fixture, bootstrap revision 0 not counted. */
  private static final int REVISIONS = 3;

  /** What each revision of the fixture serializes to; index 0 is revision 1. */
  private static final String[] CONTENT =
      {"[{\"name\":\"first\",\"from\":1,\"to\":100},{\"name\":\"second\",\"from\":2,\"to\":200}]",
          "[{\"name\":\"revised\",\"from\":1,\"to\":100},{\"name\":\"second\",\"from\":2,\"to\":200}]",
          "[{\"name\":\"third\",\"from\":1,\"to\":100},{\"name\":\"second\",\"from\":2,\"to\":200}]"};

  @TempDir
  Path temporary;

  // ---------------------------------------------------------------------------------------------
  // The store and its files
  // ---------------------------------------------------------------------------------------------

  private Path database() {
    return temporary.resolve("database");
  }

  private Path resourceDirectory() {
    return database().resolve("resources").resolve(RESOURCE);
  }

  private Path dataFile() {
    return resourceDirectory().resolve("data").resolve("sirix.data");
  }

  private Path revisionsFile() {
    return resourceDirectory().resolve("data").resolve("sirix.revisions");
  }

  private Path settingsFile() {
    return resourceDirectory().resolve("ressetting.obj");
  }

  private void extractStore() throws IOException {
    final Path directory = database();
    try (final InputStream resource = getClass().getResourceAsStream(ARCHIVE);
        final ZipInputStream archive = new ZipInputStream(resource)) {
      ZipEntry entry;
      while ((entry = archive.getNextEntry()) != null) {
        final Path destination = directory.resolve(entry.getName()).normalize();
        assertTrue(destination.startsWith(directory), entry.getName());
        if (entry.isDirectory()) {
          Files.createDirectories(destination);
        } else {
          Files.createDirectories(destination.getParent());
          Files.copy(archive, destination);
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  /** The page bytes of the committed revisions: everything behind the beacons, trailing zeros cut. */
  private byte[] committedPageBytes() throws IOException {
    final byte[] data = Files.readAllBytes(dataFile());
    int usedEnd = data.length;
    while (usedEnd > DATA_REGION_START && data[usedEnd - 1] == 0) {
      usedEnd--;
    }
    return Arrays.copyOfRange(data, DATA_REGION_START, usedEnd);
  }

  // ---------------------------------------------------------------------------------------------
  // Beacons and settings, written by hand
  // ---------------------------------------------------------------------------------------------

  /**
   * FMT-205: the uber page of a store without features, {@code [kind][version][flags][i32 count]}.
   */
  private static byte[] plainUberPage(final int revisionCount) {
    return ByteBuffer.allocate(7)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put(new byte[] {3, 0, 0})
                     .putInt(revisionCount)
                     .array();
  }

  /** FMT-205: the uber page with the three feature words in the required kind-local entry 0xC1. */
  private static byte[] featureUberPage(final int incompat, final int readOnlyCompat, final int compat,
      final int revisionCount) {
    return ByteBuffer.allocate(22)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put(new byte[] {3, 0, (byte) 0x80, 14, (byte) 0xC1, 12})
                     .putInt(incompat)
                     .putInt(readOnlyCompat)
                     .putInt(compat)
                     .putInt(revisionCount)
                     .array();
  }

  /**
   * FMT-203 and FMT-205: an uber page without features whose extension block holds one optional
   * shared entry no 1.0 reader knows, tag {@code 0x05} with three payload bytes.
   */
  private static byte[] uberPageWithUnknownOptionalEntry(final int revisionCount) {
    return ByteBuffer.allocate(13)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put(new byte[] {3, 0, (byte) 0x80, 5, 0x05, 3, (byte) 0xAA, (byte) 0xBB, (byte) 0xCC})
                     .putInt(revisionCount)
                     .array();
  }

  /**
   * FMT-107: {@code [u32 length][uber payload][XXH3-64 of the payload, big-endian]} at the head of
   * each beacon slot. The revision-record ring at the tail of the slot is left as it is.
   */
  private void replaceBeacons(final byte[] uberPayload) throws IOException {
    final ByteBuffer head = ByteBuffer.allocate(BEACON_SLOT_BYTES - TAIL_LOG_BYTES).order(ByteOrder.LITTLE_ENDIAN);
    head.putInt(uberPayload.length).put(uberPayload);
    head.order(ByteOrder.BIG_ENDIAN).putLong(LongHashFunction.xx3().hashBytes(uberPayload));
    try (final FileChannel channel = FileChannel.open(dataFile(), StandardOpenOption.WRITE)) {
      for (final long offset : new long[] {PRIMARY_BEACON, SECONDARY_BEACON}) {
        head.clear();
        while (head.hasRemaining()) {
          channel.write(head, offset + head.position());
        }
      }
      channel.force(true);
    }
    Databases.clearGlobalCaches();
  }

  /** The uber payload of the primary beacon as it is on disk. */
  private byte[] primaryUberPayload() throws IOException {
    final byte[] data = Files.readAllBytes(dataFile());
    final int length =
        ByteBuffer.wrap(data, (int) PRIMARY_BEACON, Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).getInt();
    return Arrays.copyOfRange(data, (int) PRIMARY_BEACON + Integer.BYTES,
        (int) PRIMARY_BEACON + Integer.BYTES + length);
  }

  // ---------------------------------------------------------------------------------------------
  // What a reader and a writer are asked to do
  // ---------------------------------------------------------------------------------------------

  private static String serialized(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out, revision).build().call();
    return out.toString();
  }

  private static Set<Long> keys(final Iterator<NodeReferences> postings) {
    final Set<Long> keys = new HashSet<>();
    while (postings.hasNext()) {
      final var iterator = postings.next().nodeKeyIterator();
      while (iterator.hasNext()) {
        keys.add(iterator.next());
      }
    }
    return keys;
  }

  /** The node keys of the two {@code name} values, in document order. */
  private static Set<Long> nameValueKeys(final JsonNodeReadOnlyTrx reader) {
    final Set<Long> keys = new HashSet<>();
    reader.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(reader);
    while (axis.hasNext()) {
      axis.nextLong();
      if (reader.isStringValue()) {
        keys.add(reader.getNodeKey());
      }
    }
    return keys;
  }

  /**
   * Reads every committed revision: its whole content, with every document page passing checksum
   * verification, and the path index of its {@code name} fields.
   */
  private static void assertEveryRevisionReads(final JsonResourceSession session) {
    assertTrue(session.getResourceConfig().verifyChecksumsOnRead, "the fixture verifies checksums on read");
    assertEquals(REVISIONS, session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= REVISIONS; revision++) {
      assertEquals(CONTENT[revision - 1], serialized(session, revision), "revision " + revision);
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        final JsonIndexController controller = session.getRtxIndexController(revision);
        final Set<Long> indexed = keys(controller.openPathIndex(reader.getStorageEngineReader(),
            controller.getIndexes().getIndexDef(0, IndexType.PATH), null));
        assertEquals(nameValueKeys(reader), indexed, "path index of revision " + revision);
        assertEquals(2, indexed.size(), "revision " + revision);
      }
    }
  }

  /** Commits one more revision that replaces the first name, and returns its number. */
  private static int commitOneMoreRevision(final JsonResourceSession session) {
    try (final JsonNodeTrx trx = session.beginNodeTrx()) {
      trx.moveToDocumentRoot();
      final DescendantAxis axis = new DescendantAxis(trx);
      while (axis.hasNext()) {
        axis.nextLong();
        if (trx.isStringValue()) {
          break;
        }
      }
      trx.setStringValue("fourth");
      trx.commit();
    }
    return session.getMostRecentRevisionNumber();
  }

  private static final String FOURTH =
      "[{\"name\":\"fourth\",\"from\":1,\"to\":100},{\"name\":\"second\",\"from\":2,\"to\":200}]";

  /** Reads every revision, commits a fourth, and requires the earlier page bytes to be unchanged. */
  private void assertReadsAndAcceptsACommit() throws IOException {
    final byte[] before = committedPageBytes();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(database());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEveryRevisionReads(session);
      assertEquals(REVISIONS + 1, commitOneMoreRevision(session));
    }
    final byte[] after = committedPageBytes();
    assertTrue(after.length > before.length, "the commit appended pages");
    assertArrayEquals(before, Arrays.copyOf(after, before.length), "the pages of earlier revisions are unchanged");
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(database());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(FOURTH, serialized(session, REVISIONS + 1));
      for (int revision = 1; revision <= REVISIONS; revision++) {
        assertEquals(CONTENT[revision - 1], serialized(session, revision),
            "revision " + revision + " after the commit");
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Rule 1: an older store on a newer reader
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("the checked-in archive is the store the description names, byte for byte")
  void theArchiveIsImmutable() throws IOException, NoSuchAlgorithmException {
    final byte[] archive;
    try (final InputStream resource = getClass().getResourceAsStream(ARCHIVE)) {
      archive = resource.readAllBytes();
    }
    assertEquals(ARCHIVE_SHA_256, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(archive)),
        "the archive is an earlier writer's store and is never regenerated (FMT-403)");
  }

  @Test
  @DisplayName("a store written by 1.0 reads in every revision, accepts a commit and keeps its earlier bytes")
  void olderStoreOnANewerReader() throws IOException {
    extractStore();
    assertArrayEquals(plainUberPage(REVISIONS + 1), primaryUberPayload(), "the fixture carries no feature");
    assertReadsAndAcceptsACommit();
  }

  // ---------------------------------------------------------------------------------------------
  // Rule 2: a newer store without a feature bit a 1.0 engine does not know
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("a store with an unknown optional entry and an extensions object is accepted like a 1.0 store")
  void newerStoreWithoutAnUnknownFeatureBit() throws IOException {
    extractStore();
    replaceBeacons(uberPageWithUnknownOptionalEntry(REVISIONS + 1));
    final JsonObject settings = JsonParser.parseString(Files.readString(settingsFile())).getAsJsonObject();
    assertFalse(settings.has("extensions"), "the fixture has no extensions object");
    settings.add("extensions", JsonParser.parseString("{\"laterSetting\":{\"nested\":[1,2,3]},\"flag\":true}"));
    StoreTextFiles.writeSettings(settingsFile(), settings.toString());

    assertReadsAndAcceptsACommit();
    // FMT-203: the entry describes the image it sat in; the uber page this writer wrote has none.
    assertArrayEquals(plainUberPage(REVISIONS + 2), primaryUberPayload(),
        "the rewritten uber page drops the entry it did not know");
  }

  // ---------------------------------------------------------------------------------------------
  // Rule 3: a newer store with an unknown bit, one word at a time
  // ---------------------------------------------------------------------------------------------

  private void assertNoByteChanged(final byte[] data, final byte[] revisions, final byte[] settings)
      throws IOException {
    assertArrayEquals(data, Files.readAllBytes(dataFile()), "sirix.data is byte-identical");
    assertArrayEquals(revisions, Files.readAllBytes(revisionsFile()), "sirix.revisions is byte-identical");
    assertArrayEquals(settings, Files.readAllBytes(settingsFile()), "the settings are byte-identical");
  }

  /** Bit 1 is reserved (FMT-225), bit 9 is unassigned, bit 30 belongs to extensions (FMT-226). */
  @ParameterizedTest
  @ValueSource(ints = {0x00000002, 0x00000200, 0x40000000})
  @DisplayName("an unknown incompat bit refuses every access at open and changes no byte")
  void newerStoreWithAnUnknownIncompatBit(final int bit) throws IOException {
    extractStore();
    replaceBeacons(featureUberPage(bit, 0, 0, REVISIONS + 1));
    final byte[] data = Files.readAllBytes(dataFile());
    final byte[] revisions = Files.readAllBytes(revisionsFile());
    final byte[] settings = Files.readAllBytes(settingsFile());
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(database())) {
      final UnsupportedStoreFeatureException refusal =
          assertThrows(UnsupportedStoreFeatureException.class, () -> database.beginResourceSession(RESOURCE));
      assertTrue(refusal.getMessage().contains("Unknown store feature bits in incompat: 0x" + Integer.toHexString(bit)),
          refusal.getMessage());
      assertTrue(refusal.getMessage().contains("upgrade"), refusal.getMessage());
      assertEquals(bit == 0x00000002, refusal.getMessage().contains("incompat bit 0x2 is reserved for redactions"),
          refusal.getMessage());
    }
    assertThrows(UnsupportedStoreFeatureException.class,
        () -> BackupManager.backupDatabase(database(), temporary.resolve("backup")));
    assertFalse(Files.exists(temporary.resolve("backup")));
    assertNoByteChanged(data, revisions, settings);
  }

  /** Bit 1 is reserved (FMT-225) and bit 9 unassigned; each alone and beside the known bit 0. */
  @ParameterizedTest
  @ValueSource(ints = {0x00000002, 0x00000003, 0x00000200, 0x00000201})
  @DisplayName("an unknown readOnlyCompat bit leaves every revision readable and refuses writers and tools")
  void newerStoreWithAnUnknownReadOnlyCompatBit(final int word) throws IOException {
    extractStore();
    replaceBeacons(featureUberPage(0, word, 0, REVISIONS + 1));
    final byte[] data = Files.readAllBytes(dataFile());
    final byte[] revisions = Files.readAllBytes(revisionsFile());
    final byte[] settings = Files.readAllBytes(settingsFile());
    final int unknown = word & ~StoreFeatures.CONDITIONAL_WRITE_METADATA;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(database());
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEveryRevisionReads(session);
      final UnsupportedStoreFeatureException refusal =
          assertThrows(UnsupportedStoreFeatureException.class, session::beginNodeTrx);
      assertTrue(
          refusal.getMessage()
                 .contains("Unknown store feature bits in readOnlyCompat: 0x" + Integer.toHexString(unknown)),
          refusal.getMessage());
      assertEquals((word & 0x2) != 0,
          refusal.getMessage().contains("readOnlyCompat bit 0x2 is reserved for blinded node hashes"),
          refusal.getMessage());
      // The refusal is not a one-time event: reads still work and a second writer is refused too.
      assertEquals(CONTENT[REVISIONS - 1], serialized(session, REVISIONS));
      assertThrows(UnsupportedStoreFeatureException.class, session::beginNodeTrx);
    }
    assertThrows(UnsupportedStoreFeatureException.class,
        () -> BackupManager.backupDatabase(database(), temporary.resolve("backup")));
    assertFalse(Files.exists(temporary.resolve("backup")));
    assertNoByteChanged(data, revisions, settings);
  }

  /** Bit 0 is reserved (FMT-225), bit 9 is unassigned, bit 30 belongs to extensions (FMT-226). */
  @ParameterizedTest
  @ValueSource(ints = {0x00000001, 0x00000200, 0x40000000})
  @DisplayName("an unknown compat bit is ignored by readers and writers, kept by a commit, and refuses tools")
  void newerStoreWithAnUnknownCompatBit(final int bit) throws IOException {
    extractStore();
    replaceBeacons(featureUberPage(0, 0, bit, REVISIONS + 1));
    final byte[] data = Files.readAllBytes(dataFile());
    final byte[] revisions = Files.readAllBytes(revisionsFile());
    final byte[] settings = Files.readAllBytes(settingsFile());
    final UnsupportedStoreFeatureException refusal = assertThrows(UnsupportedStoreFeatureException.class,
        () -> BackupManager.backupDatabase(database(), temporary.resolve("backup")));
    assertTrue(refusal.getMessage().contains("Unknown store feature bits in compat: 0x" + Integer.toHexString(bit)),
        refusal.getMessage());
    assertEquals(bit == 0x00000001, refusal.getMessage().contains("compat bit 0x1 is reserved for a retention horizon"),
        refusal.getMessage());
    assertFalse(Files.exists(temporary.resolve("backup")));
    assertNoByteChanged(data, revisions, settings);

    Databases.clearGlobalCaches();
    assertReadsAndAcceptsACommit();
    // FMT-205: a commit never clears a feature word, known or not.
    assertArrayEquals(featureUberPage(0, 0, bit, REVISIONS + 2), primaryUberPayload(),
        "the commit kept the compat bit it does not know");
  }

  // ---------------------------------------------------------------------------------------------
  // How the archive was produced
  // ---------------------------------------------------------------------------------------------

  /**
   * Writes the archive to the directory named by {@code -Dsirix.format.writeCompatFixture}. Run it
   * only together with a deliberate format change before the 1.0 release, and never after it: FMT-403
   * and FMT-208 make the released store immutable.
   */
  @Test
  @EnabledIfSystemProperty(named = "sirix.format.writeCompatFixture", matches = ".+")
  void writeFixture() throws IOException {
    final Path directory = temporary.resolve("generated");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .buildPathStatistics(true)
                                                   .validTimeConfig(new ValidTimeConfig("/[]/from", "/[]/to"))
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(CONTENT[0]), JsonNodeTrx.Commit.NO);
        final var name = parse("/[]/name", PathParser.Type.JSON);
        final var from = parse("/[]/from", PathParser.Type.JSON);
        final var to = parse("/[]/to", PathParser.Type.JSON);
        session.getWtxIndexController(trx.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
                   IndexDefs.createPathIdxDef(Set.of(name), 0, IndexDef.DbType.JSON),
                   IndexDefs.createCASIdxDef(false, Type.STR, Set.of(name), 0, IndexDef.DbType.JSON),
                   IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON), List.of(name, from, to),
                       List.of(Type.STR, Type.LON, Type.LON), 0, IndexDef.DbType.JSON),
                   IndexDefs.createValidTimeIdxDef(Set.of(from, to), 0, IndexDef.DbType.JSON)), trx);
        trx.commit();
        trx.moveToDocumentRoot();
        final DescendantAxis axis = new DescendantAxis(trx);
        while (axis.hasNext()) {
          axis.nextLong();
          if (trx.isStringValue()) {
            break;
          }
        }
        trx.setStringValue("revised");
        trx.commit();
        trx.setStringValue("third");
        trx.commit();
      }
    }
    Databases.clearGlobalCaches();
    final Path target = Path.of(System.getProperty("sirix.format.writeCompatFixture")).resolve("compat-1-0-store.zip");
    Files.createDirectories(target.getParent());
    try (final OutputStream file = Files.newOutputStream(target);
        final ZipOutputStream archive = new ZipOutputStream(file);
        final Stream<Path> files = Files.walk(directory)) {
      for (final Path path : files.sorted().toList()) {
        final String name = directory.relativize(path).toString().replace('\\', '/');
        if (name.isEmpty() || name.endsWith(".lock")) {
          continue;
        }
        if (Files.isDirectory(path)) {
          archive.putNextEntry(new ZipEntry(name + "/"));
        } else {
          archive.putNextEntry(new ZipEntry(name));
          Files.copy(path, archive);
        }
        archive.closeEntry();
      }
    }
  }
}
