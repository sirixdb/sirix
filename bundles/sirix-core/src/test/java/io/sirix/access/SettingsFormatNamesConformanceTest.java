package io.sirix.access;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeSerializerImpl;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.RecordSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CONF-113: settings name formats, and hold neither class names nor the place of a store. */
@Verifies("CONF-113")
final class SettingsFormatNamesConformanceTest {

  private static final String RESOURCE = "records";

  @TempDir
  Path temporary;

  private Path root;

  @BeforeEach
  void resolveRoot() throws IOException {
    // Database admission resolves symbolic links, and an encryptor compares paths.
    root = temporary.toRealPath();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("every handler and the record form are written by their format names")
  void settingsHoldFormatNames() throws IOException {
    // Written without opening the resource: lz4 and an encryptor cannot run in one pipeline.
    final Path database = root.resolve("named-store");
    writeSettings(database, new DeflateCompressor(), new FFILz4Compressor(), new Encryptor(resource(database)));

    final JsonObject settings = settings(database);
    assertEquals(JsonParser.parseString("[\"deflate\",\"lz4\",\"encryptor\"]"), settings.get("byteHandlers"));
    assertEquals("default", settings.get("persistenter").getAsString());

    final ResourceConfiguration read = ResourceConfiguration.deserialize(resource(database));
    final List<ByteHandler> handlers = read.byteHandlePipeline.getComponents();
    assertEquals(3, handlers.size());
    assertInstanceOf(DeflateCompressor.class, handlers.get(0));
    assertInstanceOf(FFILz4Compressor.class, handlers.get(1));
    assertEquals(new Encryptor(resource(database)), handlers.get(2));
    assertInstanceOf(NodeSerializerImpl.class, read.recordPersister);
  }

  @Test
  @DisplayName("no settings file holds a class name or a part of the path of the store")
  void settingsHoldNoClassAndNoPlace() throws IOException {
    final Path database = root.resolve("a-telling-directory");
    writeSettings(database, new FFILz4Compressor(), new Encryptor(resource(database)));

    for (final Path file : List.of(settingsFile(database), database.resolve("dbsetting.obj"))) {
      final String text = Files.readString(file);
      assertFalse(text.contains("io.sirix"), text);
      assertFalse(text.contains("a-telling-directory"), text);
      assertFalse(text.contains(root.getFileName().toString()), text);
    }
  }

  @Test
  @DisplayName("an encrypted database that moved opens with the key that moved with it")
  void movedEncryptedDatabaseOpens() throws IOException {
    final Path before = root.resolve("before");
    create(before, new Encryptor(resource(before)));
    writeRevisions(before);
    final Path after = root.resolve("other").resolve("after");
    Files.createDirectories(after.getParent());
    Files.move(before, after);

    Databases.clearGlobalCaches();
    assertRevisionsReadAndACommitSucceeds(after);
  }

  @Test
  @DisplayName("a backup of an encrypted database opens where it is restored")
  void restoredEncryptedBackupOpens() throws IOException {
    final Path before = root.resolve("before");
    create(before, new Encryptor(resource(before)));
    writeRevisions(before);
    final Path backup = root.resolve("backup");
    final Path restored = root.resolve("restored");
    Databases.clearGlobalCaches();
    BackupManager.backupDatabase(before, backup);
    BackupManager.restoreDatabase(backup, restored);
    Files.move(before, root.resolve("out-of-reach"));

    Databases.clearGlobalCaches();
    assertRevisionsReadAndACommitSucceeds(restored);
  }

  @Test
  @DisplayName("a derived resource names the encryptor and reads the key of its source")
  void derivedResourceUsesTheKeyOfItsSource() throws IOException {
    final Path database = root.resolve("derived");
    create(database, new Encryptor(resource(database)));
    final Path derived = resource(database).resolveSibling(RESOURCE + "$derived");
    copyDirectory(resource(database), derived);

    final ResourceConfiguration read = ResourceConfiguration.deserialize(derived);
    assertEquals(List.of(new Encryptor(resource(database))), read.byteHandlePipeline.getComponents());
    ResourceConfiguration.serialize(read);
    assertEquals(JsonParser.parseString("[\"encryptor\"]"),
        JsonParser.parseString(Files.readString(derived.resolve("ressetting.obj")))
                  .getAsJsonObject()
                  .get("byteHandlers"));
  }

  @Test
  @DisplayName("the directory of another resource is kept as the caller gave it, also after a move")
  void externalKeyDirectoryIsKept() throws IOException {
    final Path owner = root.resolve("owner");
    create(owner, new Encryptor(resource(owner)));
    final Path before = root.resolve("before");
    create(before, new Encryptor(resource(owner)));
    writeRevisions(before);

    final JsonArray expected = new JsonArray();
    final JsonObject external = new JsonObject();
    external.addProperty("encryptor", resource(owner).toString());
    expected.add(external);
    assertEquals(expected, settings(before).get("byteHandlers"));

    final Path after = root.resolve("after");
    Files.move(before, after);
    Databases.clearGlobalCaches();
    assertRevisionsReadAndACommitSucceeds(after);
    assertEquals(expected, settings(after).get("byteHandlers"));
  }

  @ParameterizedTest(name = "byteHandlers {0}")
  @ValueSource(strings = {"[\"zstd\"]", "[\"LZ4\"]", "[\"io.sirix.io.bytepipe.FFILz4Compressor\"]",
      "[{\"io.sirix.io.bytepipe.FFILz4Compressor\":null}]", "[{\"lz4\":null}]", "[{}]", "[7]", "[null]",
      "[{\"encryptor\":7}]", "[{\"encryptor\":\"/k\",\"more\":1}]", "\"lz4\""})
  void unknownHandlersAreRefused(final String value) throws IOException {
    final Path database = root.resolve("refused");
    create(database, new FFILz4Compressor());
    assertRefused(database, "byteHandlers", JsonParser.parseString(value));
  }

  @ParameterizedTest(name = "persistenter {0}")
  @ValueSource(strings = {"Default", "io.sirix.node.NodeSerializerImpl", "java.lang.Object", ""})
  void unknownRecordFormsAreRefused(final String value) throws IOException {
    final Path database = root.resolve("refused");
    create(database);
    final SirixIOException refusal = assertRefused(database, "persistenter", new JsonPrimitive(value));
    assertTrue(refusal.getMessage().contains("'" + value + "'"), refusal.getMessage());
  }

  @Test
  @DisplayName("the class-named members of development stores are refused")
  void formerMemberIsRefused() throws IOException {
    final Path database = root.resolve("former");
    create(database);
    final String text = Files.readString(settingsFile(database));
    StoreTextFiles.writeSettings(settingsFile(database), text.replace("\"byteHandlers\"", "\"byteHandlerClasses\""));
    final var resourceValue = resource(database);
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(resourceValue));
    assertTrue(refusal.getMessage().contains("byteHandlerClasses"), refusal.getMessage());
  }

  @ParameterizedTest(name = "unnamed serializer {0}, unnamed handler {1}")
  @CsvSource({"true,false", "false,true"})
  void whatHasNoNameIsNotCreated(final boolean serializer, final boolean handler) throws IOException {
    final Path database = root.resolve("unnamed");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(new ResourceConfiguration.Builder("existing").build());
      final String before = Files.readString(database.resolve("dbsetting.obj"));
      final ResourceConfiguration.Builder builder = new ResourceConfiguration.Builder(RESOURCE);
      if (serializer) {
        builder.persistenter(new ForeignSerializer());
      }
      if (handler) {
        builder.byteHandlerPipeline(new ByteHandlerPipeline(new ForeignHandler()));
      }
      final var builderValue = builder.build();
      final SirixIOException refusal = assertThrows(SirixIOException.class, () -> db.createResource(builderValue));
      assertTrue(refusal.getMessage()
                        .contains(serializer
                            ? "ForeignSerializer"
                            : "ForeignHandler"),
          refusal.getMessage());
      assertFalse(Files.exists(resource(database)), "nothing is left behind");
      assertEquals(before, Files.readString(database.resolve("dbsetting.obj")));
      assertTrue(db.createResource(new ResourceConfiguration.Builder(RESOURCE).build()), "the name stays free");
    }
  }

  @Test
  @DisplayName("a refused rewrite leaves the settings as they were")
  void refusedRewriteKeepsTheSettings() throws IOException {
    final Path database = root.resolve("rewrite");
    create(database);
    final String before = Files.readString(settingsFile(database));
    final ResourceConfiguration foreign =
        new ResourceConfiguration.Builder(RESOURCE).persistenter(new ForeignSerializer()).build();
    foreign.setDatabaseConfiguration(new DatabaseConfiguration(database));
    assertThrows(SirixIOException.class, () -> ResourceConfiguration.serialize(foreign));
    assertEquals(before, Files.readString(settingsFile(database)));
  }

  @Test
  @DisplayName("dbsetting.obj has no path, and a file member is refused")
  void databaseSettingsHoldNoPath() throws IOException {
    final Path database = root.resolve("database");
    create(database);
    final Path file = database.resolve("dbsetting.obj");
    final String text = Files.readString(file);
    assertFalse(JsonParser.parseString(text).getAsJsonObject().has("file"), text);
    StoreTextFiles.writeSettings(file, "{\"file\":\"/somewhere\"," + text.substring(1));
    Databases.clearGlobalCaches();
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> DatabaseConfiguration.deserialize(database));
    assertTrue(refusal.getMessage().contains("'file'"), refusal.getMessage());
  }

  private SirixIOException assertRefused(final Path database, final String member, final JsonElement value)
      throws IOException {
    final JsonObject settings = settings(database);
    settings.add(member, value);
    StoreTextFiles.writeSettings(settingsFile(database), settings.toString());
    final String before = Files.readString(settingsFile(database));
    final var resourceValue = resource(database);
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(resourceValue));
    assertTrue(refusal.getMessage().contains(member), refusal.getMessage());
    assertEquals(before, Files.readString(settingsFile(database)));
    return refusal;
  }

  private static void create(final Path database, final ByteHandler... handlers) {
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      assertTrue(db.createResource(
          new ResourceConfiguration.Builder(RESOURCE).storageType(StorageType.FILE_CHANNEL)
                                                     .byteHandlerPipeline(new ByteHandlerPipeline(handlers))
                                                     .build()));
    }
  }

  private static void writeSettings(final Path database, final ByteHandler... handlers) throws IOException {
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder(RESOURCE).byteHandlerPipeline(new ByteHandlerPipeline(handlers)).build();
    configuration.setDatabaseConfiguration(new DatabaseConfiguration(database).setDatabaseType(DatabaseType.JSON));
    Files.createDirectories(resource(database));
    ResourceConfiguration.serialize(configuration);
  }

  private static void writeRevisions(final Path database) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
      setFirst(writer, 2);
    }
  }

  private static void assertRevisionsReadAndACommitSucceeds(final Path database) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      assertEquals(1, first(session, 1));
      assertEquals(2, first(session, 2));
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        setFirst(writer, 3);
      }
      assertEquals(3, first(session, 3));
      assertEquals(1, first(session, 1));
    }
  }

  private static void setFirst(final JsonNodeTrx writer, final int value) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.setNumberValue(value);
    writer.commit();
  }

  private static int first(final JsonResourceSession session, final int revision) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToFirstChild());
      return reader.getNumberValue().intValue();
    }
  }

  private static void copyDirectory(final Path from, final Path to) throws IOException {
    try (final Stream<Path> entries = Files.walk(from)) {
      for (final Path entry : entries.toList()) {
        Files.copy(entry, to.resolve(from.relativize(entry).toString()));
      }
    }
  }

  private static Path resource(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE);
  }

  private static Path settingsFile(final Path database) {
    return resource(database).resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
  }

  private static JsonObject settings(final Path database) throws IOException {
    return JsonParser.parseString(Files.readString(settingsFile(database), StandardCharsets.UTF_8)).getAsJsonObject();
  }

  /** A handler the format has no name for. */
  private static final class ForeignHandler implements ByteHandler {
    @Override
    public OutputStream serialize(final OutputStream toSerialize) {
      return toSerialize;
    }

    @Override
    public InputStream deserialize(final InputStream toDeserialize) {
      return toDeserialize;
    }

    @Override
    public ByteHandler getInstance() {
      return this;
    }
  }

  /** A record form the format has no name for. */
  private static final class ForeignSerializer implements RecordSerializer {
    @Override
    public DataRecord deserialize(final BytesIn<?> source, final long recordID, final byte[] deweyID,
        final ResourceConfiguration resourceConfiguration) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void serialize(final BytesOut<?> sink, final DataRecord dataRecord,
        final ResourceConfiguration resourceConfiguration) {
      throw new UnsupportedOperationException();
    }
  }
}
