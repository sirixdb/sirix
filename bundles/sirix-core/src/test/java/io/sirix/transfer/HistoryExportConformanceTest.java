package io.sirix.transfer;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.spec.Verifies;
import io.sirix.utils.CommitTimestamps;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.add;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.sha256;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What an export covers, refuses and leaves alone (FMT-602). */
@Verifies("FMT-602")
class HistoryExportConformanceTest {

  private static final TransferTestSupport.Edit APPEND = (writer, _) -> {
    writer.moveTo(1);
    writer.insertNumberValueAsLastChild(7);
  };

  @TempDir
  Path directory;

  @Test
  void theSameHistoryGivesTheSameBytesAndStaysUnchanged() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND, APPEND);
    export(source);
    final Map<String, String> files = files(source);

    final byte[] first = export(source);
    Databases.clearGlobalCaches();

    assertArrayEquals(first, export(source));
    assertEquals(files, files(source));
  }

  @Test
  void resourcesAreWrittenInTheOrderOfTheirNamesAndOneCanBeChosen() throws IOException {
    final Path source = write(directory.resolve("source"), ResourceConfiguration.newBuilder("b"), insert("[1]"));
    add(source, ResourceConfiguration.newBuilder("c"), insert("[2]"), APPEND);
    add(source, ResourceConfiguration.newBuilder("a"));

    try (var database = Databases.openJsonDatabase(source)) {
      final var all = new ByteArrayOutputStream();
      assertEquals(
          List.of(new TransferredResource("a", 0), new TransferredResource("b", 1), new TransferredResource("c", 2)),
          new HistoryExport(database).write(all));
      assertEquals(List.of("a", "b", "c"), List.copyOf(PlainReader.read(all.toByteArray()).keySet()));
      final var one = new ByteArrayOutputStream();
      assertEquals(List.of(new TransferredResource("b", 1)), new HistoryExport(database).resource("b").write(one));
      assertEquals(List.of("b"), List.copyOf(PlainReader.read(one.toByteArray()).keySet()));
    }
  }

  @Test
  void aResourceThatDoesNotExistIsRefused() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1]"));
    try (var database = Databases.openJsonDatabase(source)) {
      final var refusal = assertThrows(SirixUsageException.class,
          () -> new HistoryExport(database).resource("other").write(OutputStream.nullOutputStream()));
      assertTrue(refusal.getMessage().contains("other"), refusal.getMessage());
    }
  }

  @Test
  void aWriterMayCommitBesideAnExport() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND);
    final byte[] before = export(source);
    try (var database = Databases.openJsonDatabase(source);
        var session = database.beginResourceSession(RESOURCE);
        var writer = session.beginNodeTrx()) {
      writer.moveTo(1);
      writer.insertStringValueAsLastChild("not committed");
      final var out = new CommitOnce(writer);

      assertEquals(List.of(new TransferredResource(RESOURCE, 2)), new HistoryExport(database).write(out));

      assertArrayEquals(before, out.toByteArray());
      assertEquals(3, session.getMostRecentRevisionNumber());
      assertFalse(session.isClosed(), "the session of the caller stays open");
    }
  }

  /** Commits the writer when the export writes for the first time. */
  private static final class CommitOnce extends ByteArrayOutputStream {
    private final JsonNodeTrx writer;
    private boolean committed;

    CommitOnce(final JsonNodeTrx writer) {
      this.writer = writer;
    }

    @Override
    public synchronized void write(final byte[] bytes, final int offset, final int length) {
      if (!committed) {
        committed = true;
        writer.commit();
      }
      super.write(bytes, offset, length);
    }

    @Override
    public void close() {
      throw new AssertionError("the stream belongs to the caller");
    }
  }

  @Test
  void anExportReleasesItsReadersAlsoWhenTheStreamFails() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1,2]"), APPEND, APPEND);
    final int length = export(source).length;
    try (var database = Databases.openJsonDatabase(source);
        var session = database.beginResourceSession(RESOURCE)) {
      final int open = openReaders(session);
      new HistoryExport(database).write(OutputStream.nullOutputStream());
      assertEquals(open, openReaders(session));
      for (final int working : new int[] {0, 1, length - 1}) {
        final OutputStream broken = new OutputStream() {
          private int written;

          @Override
          public void write(final int value) throws IOException {
            if (written++ == working) {
              throw new IOException("the disk is full");
            }
          }
        };
        assertEquals("the disk is full",
            assertThrows(IOException.class, () -> new HistoryExport(database).write(broken)).getMessage());
        assertEquals(open, openReaders(session));
      }
    }
  }

  @Test
  void anEncryptedResourceIsExportedOnlyWhenPlaintextIsAllowed() throws IOException {
    final Path source = directory.resolve("source");
    write(source, encrypted(source), insert("[\"a secret\"]"));
    final byte[] export = export(source);
    try (var database = Databases.openJsonDatabase(source)) {
      final var out = new ByteArrayOutputStream();
      final var refusal = assertThrows(SirixUsageException.class, () -> new HistoryExport(database).write(out));
      assertTrue(refusal.getMessage().contains(RESOURCE) && refusal.getMessage().contains("encrypted"),
          refusal.getMessage());
      assertEquals(0, out.size());
    }
    assertEquals("[\"a secret\"]", PlainReader.read(export).get(RESOURCE).getLast().document());
    // The export holds no key: the copy has one of its own.
    load(export, directory.resolve("copy"));
    final String key = "encryptionKey.json";
    assertFalse(Arrays.equals(Files.readAllBytes(find(source, key)),
        Files.readAllBytes(find(directory.resolve("copy"), key))));
    assertArrayEquals(export, export(directory.resolve("copy")));
  }

  private static ResourceConfiguration.Builder encrypted(final Path database) {
    return settings().byteHandlerPipeline(new ByteHandlerPipeline(
        new Encryptor(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE))));
  }

  private static Path find(final Path in, final String name) throws IOException {
    try (var paths = Files.walk(in)) {
      return paths.filter(path -> path.getFileName().toString().equals(name)).findFirst().orElseThrow();
    }
  }

  @Test
  void aVectorIndexInAnyRevisionIsRefused() throws IOException {
    final Path source = write(directory.resolve("source"), settings(), insert("[1]"), (writer, _) -> {
      final IndexDef vector = IndexDefs.createVectorIdxDef(4, "L2", Set.of(), 1, IndexDef.DbType.JSON);
      final var index = new JsonVectorIndexImpl();
      index.createIndex(writer.getStorageEngineWriter(), vector, DatabaseType.JSON);
      index.insertVector(writer.getStorageEngineWriter(), vector, 2, new float[] {1, 0, 0, 0});
    }, (writer, _) -> writer.revertTo(1));
    try (var database = Databases.openJsonDatabase(source)) {
      final var out = new ByteArrayOutputStream();
      final var refusal = assertThrows(SirixUsageException.class, () -> new HistoryExport(database).write(out));
      assertTrue(refusal.getMessage().contains(RESOURCE) && refusal.getMessage().contains("vector index")
          && refusal.getMessage().contains("revision 2"), refusal.getMessage());
      assertEquals(0, out.size());
    }
  }

  @Test
  void aHistoryWithAPrunedRevisionIsRefusedAndNamesTheOldestLeft() throws IOException {
    for (final int pruned : new int[] {1, 3}) {
      final Path source =
          write(directory.resolve("source" + pruned), settings(), insert("[1]"), APPEND, APPEND, APPEND, APPEND);
      final List<Instant> times = new ArrayList<>();
      try (var database = Databases.openJsonDatabase(source); var session = database.beginResourceSession(RESOURCE)) {
        for (int revision = pruned; revision <= pruned + 1; revision++) {
          try (var rtx = session.beginNodeReadOnlyTrx(revision)) {
            times.add(rtx.getRevisionTimestamp());
          }
        }
      }
      writeTombstone(find(source, IOStorage.REVISIONS_FILENAME), pruned, times.getFirst());
      writeTombstone(find(source, IOStorage.REVISIONS_FILENAME), pruned + 1, times.getLast());
      Databases.clearGlobalCaches();
      try (var database = Databases.openJsonDatabase(source)) {
        final var out = new ByteArrayOutputStream();
        final var refusal = assertThrows(SirixUsageException.class, () -> new HistoryExport(database).write(out));
        assertTrue(refusal.getMessage().contains(RESOURCE) && refusal.getMessage().contains("is " + (pruned + 2)),
            refusal.getMessage());
        assertEquals(0, out.size());
      }
    }
  }

  private static void writeTombstone(final Path file, final int revision, final Instant committed) throws IOException {
    final ByteBuffer buffer = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE);
    IOStorage.writePrunedRevisionRecord(buffer, CommitTimestamps.toEpochMicros(committed));
    buffer.flip();
    try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
      long offset = IOStorage.revisionsFileOffset(revision);
      while (buffer.hasRemaining()) {
        offset += channel.write(buffer, offset);
      }
    }
  }

  @Test
  void anXmlDatabaseIsRefused() {
    final Path source = directory.resolve("source");
    Databases.createXmlDatabase(new DatabaseConfiguration(source));
    try (var database = Databases.openXmlDatabase(source)) {
      final var out = new ByteArrayOutputStream();
      final var refusal = assertThrows(SirixUsageException.class, () -> new HistoryExport(database).write(out));
      assertTrue(refusal.getMessage().contains("XML"), refusal.getMessage());
      assertEquals(0, out.size());
    }
  }

  @Test
  void anInMemoryResourceIsExported() throws IOException {
    final Path source = directory.resolve("source");
    Databases.createJsonDatabase(new DatabaseConfiguration(source));
    try (var database = Databases.openJsonDatabase(source)) {
      database.createResource(settings().storageType(StorageType.IN_MEMORY).build());
      try (var session = database.beginResourceSession(RESOURCE); var writer = session.beginNodeTrx()) {
        insert("[1,{\"a\":2}]").apply(writer, session);
        writer.commit();
        final var out = new ByteArrayOutputStream();
        assertEquals(List.of(new TransferredResource(RESOURCE, 1)), new HistoryExport(database).write(out));
        assertEquals("[1,{\"a\":2}]", PlainReader.read(out.toByteArray()).get(RESOURCE).getLast().document());
        assertTrue(lines(out.toByteArray()).get(1).contains("\"storageKind\":\"IN_MEMORY\""));
      }
    }
  }

  /** The open node transactions and storage readers. */
  private static int openReaders(final JsonResourceSession session) {
    return 1000 * session.activeTrxCount()
        + ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  private static Map<String, String> files(final Path database) throws IOException {
    final var digests = new TreeMap<String, String>();
    try (var paths = Files.walk(database)) {
      for (final Path path : paths.filter(Files::isRegularFile).toList()) {
        if (path.getFileName().toString().equals(".lock")) {
          // Every process that opens the database writes itself into it.
          continue;
        }
        digests.put(database.relativize(path).toString(), sha256(Files.readAllBytes(path)));
      }
    }
    return digests;
  }
}
