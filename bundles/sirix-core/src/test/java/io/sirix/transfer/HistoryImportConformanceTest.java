package io.sirix.transfer;

import com.google.gson.JsonParser;
import com.google.gson.stream.JsonReader;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.axis.DescendantAxis;
import io.sirix.service.json.replay.JsonRevisionStream;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static io.sirix.transfer.TransferTestSupport.ADA;
import static io.sirix.transfer.TransferTestSupport.BOB;
import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.add;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.message;
import static io.sirix.transfer.TransferTestSupport.sealed;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Where an import writes to, what it carries, and that it is complete or leaves nothing. */
class HistoryImportConformanceTest {

  private static final TransferTestSupport.Edit APPEND = (writer, _) -> {
    writer.moveTo(1);
    writer.insertNumberValueAsLastChild(7);
  };

  @TempDir
  Path directory;

  @Test
  @Verifies("FMT-703")
  void aResourceIsAddedToAnExistingDatabase() throws IOException {
    final byte[] export = export(write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND));
    final Path target = write(directory.resolve("target"), ResourceConfiguration.newBuilder("other"), insert("[3]"));
    final byte[] other = export(target);

    assertEquals(List.of(new TransferredResource(RESOURCE, 2)), load(export, target));

    assertArrayEquals(export, export(target, RESOURCE));
    assertArrayEquals(other, export(target, "other"));
  }

  @Test
  @Verifies("FMT-703")
  void anExistingNameIsRefusedAndItsResourceStays() throws IOException {
    final byte[] export = export(write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND));
    final Path target = write(directory.resolve("target"), settings(), insert("[3]"));
    final byte[] before = export(target);

    final var refusal = assertThrows(SirixUsageException.class, () -> load(export, target));

    assertTrue(message(refusal).contains(RESOURCE), message(refusal));
    assertArrayEquals(before, export(target));
  }

  @Test
  @Verifies("FMT-703")
  void theOnlyResourceCanGetAnotherName() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND);
    final byte[] export = export(source);

    assertEquals(List.of(new TransferredResource("copy", 2)),
        new HistoryImport(new ByteArrayInputStream(export)).resourceName("copy").into(source));

    final List<String> expected = new ArrayList<>(lines(export));
    expected.replaceAll(line -> line.replace("{\"resource\":\"" + RESOURCE + "\"", "{\"resource\":\"copy\""));
    assertArrayEquals(sealed(expected), export(source, "copy"));
    assertArrayEquals(export, export(source, RESOURCE));
  }

  @Test
  @Verifies("FMT-703")
  void aNameForSeveralResourcesOrForNoneIsRefusedAndLeavesNothing() throws IOException {
    final Path source = write(directory.resolve("source"), ResourceConfiguration.newBuilder("a"), insert("[1]"));
    add(source, ResourceConfiguration.newBuilder("b"), insert("[2]"));
    final Path empty = directory.resolve("empty");
    Databases.createJsonDatabase(new DatabaseConfiguration(empty));
    for (final Path from : List.of(source, empty)) {
      final byte[] export = export(from);
      final Path target = directory.resolve("target");
      assertThrows(SirixUsageException.class,
          () -> new HistoryImport(new ByteArrayInputStream(export)).resourceName("c").into(target));
      assertFalse(Files.exists(target));
      try (var database = Databases.openJsonDatabase(from)) {
        assertThrows(SirixUsageException.class,
            () -> new HistoryImport(new ByteArrayInputStream(export)).resourceName("c").into(database));
        assertFalse(database.existsResource("c"));
      }
      assertArrayEquals(export, export(from));
    }
  }

  @Test
  @Verifies("FMT-703")
  void severalResourcesAreImportedTogetherOrNotAtAll() throws IOException {
    final Path source =
        write(directory.resolve("source"), ResourceConfiguration.newBuilder("a"), insert("[1]"), APPEND);
    add(source, ResourceConfiguration.newBuilder("b"));
    add(source, ResourceConfiguration.newBuilder("c"), insert("{\"x\":null}"));
    final byte[] export = export(source);

    assertEquals(
        List.of(new TransferredResource("a", 2), new TransferredResource("b", 0), new TransferredResource("c", 1)),
        load(export, directory.resolve("copy")));
    assertArrayEquals(export, export(directory.resolve("copy")));

    // The last name exists: the resources in front of it are taken back.
    final Path target = write(directory.resolve("target"), ResourceConfiguration.newBuilder("c"), insert("[3]"));
    final byte[] before = export(target);
    assertThrows(SirixUsageException.class, () -> load(export, target));
    assertArrayEquals(before, export(target));
  }

  @Test
  @Verifies("FMT-703")
  void timesAuthorsAndMessagesAreThoseOfTheSourceWithoutLeaveToSetTimes() throws IOException {
    final Path source = directory.resolve("source");
    Databases.createJsonDatabase(new DatabaseConfiguration(source));
    final List<Instant> times = List.of(Instant.parse("2001-02-03T04:05:06.000007Z"),
        Instant.parse("2001-02-03T04:05:06.000008Z"), Instant.parse("2020-01-01T00:00:00Z"));
    // Revision 0 of a resource carries the time of its creation, which no caller sets.
    final byte[] export;
    try (var database = Databases.openJsonDatabase(source, ADA)) {
      database.createResource(settings().customCommitTimestamps(false).build());
    }
    try (var database = Databases.openJsonDatabase(source, BOB);
        var session = database.beginResourceSession(RESOURCE);
        var writer = session.beginNodeTrx()) {
      insert("[]").apply(writer, session);
      writer.commit();
      APPEND.apply(writer, session);
      writer.commit("second");
      APPEND.apply(writer, session);
      writer.commit("");
    }
    // The times are changed in the text, as another tool could write them.
    final List<String> lines = new ArrayList<>(lines(export(source)));
    int next = 0;
    for (int i = 0; i < lines.size(); i++) {
      if (lines.get(i).startsWith("{\"revision\":") && !lines.get(i).startsWith("{\"revision\":0,")) {
        lines.set(i,
            lines.get(i).replaceFirst("\"committed\":\"[^\"]+\"", "\"committed\":\"" + times.get(next++) + "\""));
      } else if (lines.get(i).startsWith("{\"revision\":0,")) {
        lines.set(i, lines.get(i).replaceFirst("\"committed\":\"[^\"]+\"", "\"committed\":\"1999-12-31T23:59:59Z\""));
      }
    }
    export = sealed(lines);
    final Path copy = directory.resolve("copy");
    load(export, copy);

    assertArrayEquals(export, export(copy));
    try (var database = Databases.openJsonDatabase(copy); var session = database.beginResourceSession(RESOURCE)) {
      assertFalse(session.getResourceConfig().customCommitTimestamps());
      for (int revision = 1; revision <= 3; revision++) {
        assertEquals(revision, session.getRevisionNumber(times.get(revision - 1)));
      }
      final var history = session.getHistory();
      assertEquals(List.of(times.get(2), times.get(1), times.get(0)),
          history.stream().map(info -> info.getRevisionTimestamp()).filter(time -> times.contains(time)).toList());
      assertTrue(history.stream().filter(info -> info.getRevision() > 0).allMatch(info -> info.getUser().equals(BOB)));
      try (var writer = session.beginNodeTrx()) {
        APPEND.apply(writer, session);
        writer.commit("now");
        assertThrows(IllegalStateException.class, () -> writer.commit("then", Instant.now()));
      }
      try (var rtx = session.beginNodeReadOnlyTrx()) {
        assertTrue(rtx.getRevisionTimestamp().isAfter(times.getLast().plusSeconds(1000)));
      }
    }
  }

  @Test
  @Verifies("FMT-703")
  void theCopyGoesOnLikeTheSource() throws IOException {
    final Path source = write(directory.resolve("source"),
        settings().hashType(HashType.ROLLING).useDeweyIDs(true).storeNodeHistory(true), insert("[1,{\"a\":2}]"), APPEND,
        (writer, _) -> {
          writer.moveTo(3);
          writer.remove();
        });
    final Path copy = directory.resolve("copy");
    load(export(source), copy);

    for (final Path path : List.of(source, copy)) {
      try (var database = Databases.openJsonDatabase(path, BOB);
          var session = database.beginResourceSession(RESOURCE);
          var writer = session.beginNodeTrx()) {
        writer.moveTo(1);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"b\":[null]}"), JsonNodeTrx.Commit.NO);
        writer.commit("more");
        writer.revertTo(2);
        writer.commit("back");
      }
    }

    // Everything but the time of the commits is the same.
    assertEquals(untimed(export(source)), untimed(export(copy)));
  }

  /**
   * The flag of a repeated name belongs to the revisions that have it, and stays when the second
   * member is gone, so nothing in the content tells an import about it (FMT-506, TXN-915).
   */
  @Test
  @Verifies("FMT-703")
  @Verifies("FMT-704")
  void theFlagOfARepeatedNameIsCarriedInEveryRevision() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("{\"a\":1,\"b\":2}"), (writer, _) -> {
      writer.moveTo(1);
      writer.insertObjectRecordAsLastChild("a", new NumberValue(3));
    }, (writer, _) -> {
      writer.moveTo(1);
      writer.moveToLastChild();
      writer.remove();
    }, (writer, _) -> writer.revertTo(1));
    final Path copy = directory.resolve("copy");
    final byte[] export = export(source);
    load(export, copy);

    assertArrayEquals(export, export(copy));
    Databases.clearGlobalCaches();
    try (var database = Databases.openJsonDatabase(copy); var session = database.beginResourceSession(RESOURCE)) {
      final List<Set<String>> repeated = List.of(Set.of(), Set.of("a"), Set.of("a"), Set.of());
      for (int revision = 1; revision <= repeated.size(); revision++) {
        final Set<String> names = new HashSet<>();
        try (var summary = session.openPathSummary(revision)) {
          for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
            axis.nextLong();
            if (summary.getPathNode().isNameRepeated()) {
              names.add(summary.getName().getLocalName());
            }
          }
        }
        assertEquals(repeated.get(revision - 1), names, "revision " + revision);
      }
    }
  }

  private static List<String> untimed(final byte[] export) {
    return lines(export).stream().map(line -> line.replaceAll("\"(committed|sha256)\":\"[^\"]+\"", "")).toList();
  }

  @Test
  @Verifies("FMT-704")
  void everySettingIsCarriedAndTheIdentityIsNew() throws IOException {
    final Path source = write(directory.resolve("source"),
        settings().versioningApproach(VersioningType.DIFFERENTIAL)
                  .maxNumberOfRevisionsToRestore(5)
                  .byteHandlerPipeline(new ByteHandlerPipeline(new DeflateCompressor()))
                  .storageType(StorageType.MEMORY_MAPPED)
                  .hashType(HashType.ROLLING)
                  .useTextCompression(true)
                  .useDeweyIDs(true)
                  .deweyIdSiblingDistance(34)
                  .storeDiffs(false)
                  .customCommitTimestamps(true)
                  .storeNodeHistory(true)
                  .stringCompressionType(StringCompressionType.FSST)
                  .verifyChecksumsOnRead(false)
                  .hashAlgorithm(HashAlgorithm.values()[HashAlgorithm.values().length - 1])
                  .validTimeConfig(new ValidTimeConfig("/[]/from", "/[]/to"))
                  .buildPathStatistics(true)
                  .repairBulkInsertHashes(true)
                  .regionCompressionType(RegionCompressionType.values()[RegionCompressionType.values().length - 1])
                  .saltRecordPages(true)
                  .requirePreconditions(true),
        insert("[{\"from\":\"2020-01-01T00:00:00Z\"}]"));
    // The opposite of what can be switched off, too.
    add(source,
        ResourceConfiguration.newBuilder("off")
                             .buildPathSummary(false)
                             .descendantCounts(false)
                             .storeChildCount(false)
                             .saltRecordPages(false)
                             .repairBulkInsertHashes(false)
                             .hashType(HashType.NONE)
                             .versioningApproach(VersioningType.FULL)
                             .byteHandlerPipeline(new ByteHandlerPipeline()),
        insert("[1]"));
    final byte[] export = export(source);
    load(export, directory.resolve("copy"));

    assertArrayEquals(export, export(directory.resolve("copy")));
    try (var from = Databases.openJsonDatabase(source);
        var to = Databases.openJsonDatabase(directory.resolve("copy"))) {
      for (final String name : List.of(RESOURCE, "off")) {
        try (var expected = from.beginResourceSession(name); var actual = to.beginResourceSession(name)) {
          final ResourceConfiguration source1 = expected.getResourceConfig();
          final ResourceConfiguration copy = actual.getResourceConfig();
          assertEquals(source1.versioningType, copy.versioningType);
          assertEquals(source1.maxNumberOfRevisionsToRestore, copy.maxNumberOfRevisionsToRestore);
          assertEquals(source1.byteHandlePipeline.getComponents().size(),
              copy.byteHandlePipeline.getComponents().size());
          assertEquals(source1.storageType, copy.storageType);
          assertEquals(source1.hashType, copy.hashType);
          assertEquals(source1.useTextCompression, copy.useTextCompression);
          assertEquals(source1.withPathSummary, copy.withPathSummary);
          assertEquals(source1.areDeweyIDsStored, copy.areDeweyIDsStored);
          assertEquals(source1.deweyIdSiblingDistance, copy.deweyIdSiblingDistance);
          assertEquals(source1.storeDiffs(), copy.storeDiffs());
          assertEquals(source1.customCommitTimestamps(), copy.customCommitTimestamps());
          assertEquals(source1.storeNodeHistory(), copy.storeNodeHistory());
          assertEquals(source1.storeChildCount(), copy.storeChildCount());
          assertEquals(source1.stringCompressionType, copy.stringCompressionType);
          assertEquals(source1.verifyChecksumsOnRead, copy.verifyChecksumsOnRead);
          assertEquals(source1.hashAlgorithm, copy.hashAlgorithm);
          assertEquals(source1.withPathStatistics, copy.withPathStatistics);
          assertEquals(source1.repairBulkInsertHashes, copy.repairBulkInsertHashes);
          assertEquals(source1.regionCompressionType, copy.regionCompressionType);
          assertEquals(source1.saltRecordPages, copy.saltRecordPages);
          assertEquals(source1.hasDescendantCounts(), copy.hasDescendantCounts());
          assertEquals(source1.requiresPreconditions(), copy.requiresPreconditions());
          assertEquals(validTime(source1), validTime(copy));
          assertNotEquals(source1.resourceUuid, copy.resourceUuid);
          assertNotEquals(source1.getIncarnationId(), copy.getIncarnationId());
        }
      }
    }
  }

  /**
   * Every member of the two settings files is part of an export or named in FMT-704 as left out. A
   * member that a later version adds fails here until it is one or the other.
   */
  @Test
  @Verifies("FMT-704")
  void aSettingIsExportedOrNamedAsLeftOut() throws IOException {
    final Path source = write(directory.resolve("source"),
        settings().validTimeConfig(new ValidTimeConfig("/[]/from", "/[]/to")).requirePreconditions(true),
        insert("[1]"));
    final var known = new TreeSet<>(
        JsonParser.parseString(lines(export(source)).get(1)).getAsJsonObject().getAsJsonObject("settings").keySet());
    known.addAll(List.of("binaryEncoding", "persistenter", "resourceID", "aggregateKernel", "resourceUuid",
        "incarnationId", "checksum"));
    assertEquals(known, members(source.resolve("resources").resolve(RESOURCE).resolve("ressetting.obj")));

    assertEquals(new TreeSet<>(List.of("ID", "databaseId", "databaseType", "maxSegmentAllocationSize", "checksum")),
        members(source.resolve("dbsetting.obj")));
  }

  private static Set<String> members(final Path settings) throws IOException {
    try (var reader = new JsonReader(Files.newBufferedReader(settings))) {
      return new TreeSet<>(JsonParser.parseReader(reader).getAsJsonObject().keySet());
    }
  }

  private static String validTime(final ResourceConfiguration config) {
    final ValidTimeConfig validTime = config.getValidTimeConfig();
    return validTime == null
        ? "none"
        : validTime.getValidFromPath() + " " + validTime.getValidToPath();
  }

  @Test
  @Verifies("FMT-703")
  void anImportReadsItsStreamOnceAndLeavesItOpen() throws IOException {
    final byte[] export = export(write(directory.resolve("source"), settings(), insert("[1]")));
    final var in = new ByteArrayInputStream(export) {
      @Override
      public void close() {
        throw new AssertionError("the stream belongs to the caller");
      }
    };
    final var transfer = new HistoryImport(in);
    transfer.into(directory.resolve("copy"));
    assertThrows(IllegalStateException.class, () -> transfer.into(directory.resolve("again")));
    assertFalse(Files.exists(directory.resolve("again")));
  }

  @Test
  @Verifies("FMT-703")
  void theOpenDatabaseOfTheCallerStaysOpen() throws IOException {
    final byte[] export = export(write(directory.resolve("source"), settings(), insert("[1]")));
    final Path target = directory.resolve("target");
    Databases.createJsonDatabase(new DatabaseConfiguration(target));
    try (var database = Databases.openJsonDatabase(target)) {
      assertEquals(List.of(new TransferredResource(RESOURCE, 1)),
          new HistoryImport(new ByteArrayInputStream(export)).into(database));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals("[1]", SameAnswers.text(session, 1, false));
      }
    }
  }

  private static byte[] export(final Path database) throws IOException {
    return TransferTestSupport.export(database);
  }

  private static byte[] export(final Path database, final String resource) throws IOException {
    final var out = new ByteArrayOutputStream();
    try (var opened = Databases.openJsonDatabase(database)) {
      new HistoryExport(opened).resource(resource).write(out);
    }
    return out.toByteArray();
  }

  /**
   * An import that found changes of somebody else in its transaction would commit them as its own.
   */
  @Test
  void aRevisionIsNotImportedIntoATransactionWithChanges() throws IOException {
    final Path target = write(directory.resolve("target"), settings(), insert("[1]"));
    final var revision = (JsonRevisionStream) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonRevisionStream.class}, (_, method, _) -> {
          throw new AssertionError("the revision is not read: " + method.getName());
        });
    try (var database = Databases.openJsonDatabase(target);
        var session = database.beginResourceSession(RESOURCE);
        var writer = session.beginNodeTrx()) {
      writer.moveTo(1);
      writer.insertNumberValueAsFirstChild(0);
      assertThrows(IllegalStateException.class, () -> ((InternalJsonNodeTrx) writer).importRevision(revision));
      writer.commit();
      assertEquals("[0,1]", SameAnswers.text(session, 2, false));
    }
  }

  /** Another user of the database can take the name after the import looked for it. */
  @Test
  @Verifies("FMT-703")
  void aResourceThatAppearsDuringTheImportIsLeftAlone() throws IOException {
    final byte[] export = export(write(directory.resolve("source"), settings(), insert("[1]")));
    final Path target = directory.resolve("target");
    Databases.createJsonDatabase(new DatabaseConfiguration(target));
    int settingsEnd = 0;
    for (int line = 0; line < 2; settingsEnd++) {
      if (export[settingsEnd] == '\n') {
        line++;
      }
    }
    final var before = new ByteArrayInputStream(export, 0, settingsEnd);
    final var after = new ByteArrayInputStream(export, settingsEnd, export.length - settingsEnd);
    final var in = new InputStream() {
      private boolean created;

      @Override
      public int read() {
        throw new AssertionError("an import reads whole buffers");
      }

      @Override
      public int read(final byte[] bytes, final int offset, final int length) throws IOException {
        if (before.available() > 0) {
          return before.read(bytes, offset, length);
        }
        if (!created) {
          created = true;
          add(target, settings(), insert("[\"theirs\"]"));
        }
        return after.read(bytes, offset, length);
      }
    };

    assertThrows(SirixUsageException.class, () -> new HistoryImport(in).into(target));

    try (var database = Databases.openJsonDatabase(target);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals("[\"theirs\"]", SameAnswers.text(session, 1, false));
    }
  }

  /** A commit that changes a node twice names itself once in the history of the node (VER-207). */
  @Test
  @Verifies("FMT-703")
  void aNodeThatOneCommitChangedTwiceKeepsItsHistory() throws IOException {
    final Path source =
        write(directory.resolve("source"), settings().storeNodeHistory(true), insert("[1]"), (writer, _) -> {
          writer.moveTo(2);
          writer.setNumberValue(2);
          writer.setNumberValue(3);
        });
    final byte[] export = export(source);
    assertTrue(new String(export, StandardCharsets.UTF_8).contains("\"add\":[2]"), "test setup");
    final Path copy = directory.resolve("copy");

    load(export, copy);

    assertArrayEquals(export, export(copy));
  }
}
