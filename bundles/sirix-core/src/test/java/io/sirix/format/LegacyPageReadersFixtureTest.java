package io.sirix.format;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Store written by the 1.0 format writer (u16 HOT leaf directories), with five indexes and three
 * revisions.
 */
public final class LegacyPageReadersFixtureTest {
  @Rule
  public final TemporaryFolder temporary = new TemporaryFolder();

  @Test
  public void baseStoreReadsEveryRevisionAndAppendsWithoutRewritingOldPages() throws Exception {
    final Path directory = temporary.getRoot().toPath().resolve("database");
    try (final InputStream resource = getClass().getResourceAsStream("/format/readers-1-0-format.zip");
        final ZipInputStream archive = new ZipInputStream(resource)) {
      ZipEntry entry;
      while ((entry = archive.getNextEntry()) != null) {
        final Path destination = directory.resolve(entry.getName()).normalize();
        assertTrue(destination.startsWith(directory));
        if (entry.isDirectory()) {
          Files.createDirectories(destination);
        } else {
          Files.createDirectories(destination.getParent());
          Files.copy(archive, destination);
        }
      }
    }
    // The archive is a whole store of its writer, settings included; nothing is added to the copy.
    final Path settingsFile = directory.resolve("resources/fixture/ressetting.obj");
    final JsonObject settings = JsonParser.parseString(Files.readString(settingsFile)).getAsJsonObject();
    final long incarnationId = Long.parseUnsignedLong(settings.get("incarnationId").getAsString(), 16);
    final Path data = directory.resolve("resources/fixture/data/sirix.data");
    final byte[] before = Files.readAllBytes(data);
    int usedEnd = before.length;
    while (usedEnd > 12_288 && before[usedEnd - 1] == 0) {
      usedEnd--;
    }
    try (final var database = Databases.openJsonDatabase(directory);
        final var session = database.beginResourceSession("fixture")) {
      assertTrue(session.getResourceConfig().verifyChecksumsOnRead);
      assertEquals(incarnationId, session.getResourceConfig().getIncarnationId());
      assertEquals(3, session.getMostRecentRevisionNumber());
      final String[] expected = {"first", "revised", "third"};
      for (int revision = 1; revision <= 3; revision++) {
        try (final var trx = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(expected[revision - 1], firstString(trx));
          // Walk the rest as well, forcing every document page through checksum verification.
          trx.moveToDocumentRoot();
          final DescendantAxis axis = new DescendantAxis(trx);
          while (axis.hasNext()) {
            axis.nextLong();
          }
        }
      }
      try (final var trx = session.beginNodeTrx()) {
        assertEquals("third", firstString(trx));
        trx.setStringValue("fourth");
        trx.commit();
      }
      assertEquals(4, session.getMostRecentRevisionNumber());
    }
    final byte[] after = Files.readAllBytes(data);
    // Superblock/beacons occupy the first 12 KiB and intentionally change at commit.
    assertArrayEquals(Arrays.copyOfRange(before, 12_288, usedEnd), Arrays.copyOfRange(after, 12_288, usedEnd));
    try (final var database = Databases.openJsonDatabase(directory);
        final var session = database.beginResourceSession("fixture");
        final var current = session.beginNodeReadOnlyTrx(4);
        final var original = session.beginNodeReadOnlyTrx(1)) {
      assertEquals("fourth", firstString(current));
      assertEquals("first", firstString(original));
      assertEquals(incarnationId, session.getResourceConfig().getIncarnationId());
    }
  }

  /**
   * Writes the archive to the directory named by {@code -Dsirix.format.writeReadersFixture}. Run it
   * only together with a deliberate format change before the 1.0 release: the archive is the store a
   * previous writer left, and the test above is about reading it.
   */
  @Test
  public void writeFixture() throws IOException {
    final String target = System.getProperty("sirix.format.writeReadersFixture");
    Assume.assumeTrue("only run to produce the archive", target != null && !target.isEmpty());
    final Path directory = temporary.getRoot().toPath().resolve("generated");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("fixture")
                                                   .useDeweyIDs(true)
                                                   .buildPathStatistics(true)
                                                   .validTimeConfig(new ValidTimeConfig("/[]/from", "/[]/to"))
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("fixture");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader(
                "[{\"name\":\"first\",\"from\":1,\"to\":100},{\"name\":\"second\",\"from\":2,\"to\":200}]"),
            JsonNodeTrx.Commit.NO);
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
    final Path archivePath = Path.of(target).resolve("readers-1-0-format.zip");
    Files.createDirectories(archivePath.getParent());
    try (final OutputStream file = Files.newOutputStream(archivePath);
        final ZipOutputStream archive = new ZipOutputStream(file);
        final Stream<Path> files = Files.walk(directory)) {
      for (final Path path : files.sorted().toList()) {
        final String entry = directory.relativize(path).toString().replace('\\', '/');
        if (entry.isEmpty() || entry.endsWith(".lock")) {
          continue;
        }
        if (Files.isDirectory(path)) {
          archive.putNextEntry(new ZipEntry(entry + "/"));
        } else {
          archive.putNextEntry(new ZipEntry(entry));
          Files.copy(path, archive);
        }
        archive.closeEntry();
      }
    }
  }

  private static String firstString(final JsonNodeReadOnlyTrx trx) {
    trx.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(trx);
    while (axis.hasNext()) {
      axis.nextLong();
      if (trx.isStringValue()) {
        return trx.getValue();
      }
    }
    throw new AssertionError("Fixture contains no string value");
  }
}
