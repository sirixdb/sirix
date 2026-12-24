package io.sirix.io.memorymapped;

import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import io.brackit.query.atomic.QNm;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * TXN-404 on a platform that does not shorten a mapped file. The tests take the decision of that
 * platform; on Windows it is the real one.
 */
@Verifies("TXN-404")
final class MappedTruncateRefusalConformanceTest {
  private static final String RESOURCE = "resource";
  private static final int TARGET = 1;
  private static final int HEAD = 3;

  @TempDir
  Path directory;

  enum Model {
    JSON,
    XML
  }

  @AfterEach
  void restorePlatform() {
    MMStorage.mappedFilesCannotShrink = OS.isWindows();
  }

  @Test
  void onlyWindowsRefusesToShortenAMappedFile() {
    assertEquals(OS.isWindows(), MMStorage.mappedFilesCannotShrink);
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void refusesBeforeAnythingChanges(final Model model) throws Exception {
    MMStorage.mappedFilesCannotShrink = true;
    try (Database<? extends ResourceSession<?, ?>> database = create(model, StorageType.MEMORY_MAPPED);
        ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        change(writer, "r4");
        final Map<String, String> files = files(session);
        final String incarnation = incarnationId(session);
        final List<?> history = session.getHistory();

        assertRefusal(() -> writer.truncateTo(TARGET));
        // A reader above the target does not change the answer: closing it would not help.
        try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(HEAD)) {
          assertRefusal(() -> writer.truncateTo(TARGET));
          assertEquals("r3", label(reader));
        }
        assertThrows(IllegalArgumentException.class, () -> writer.truncateTo(HEAD + 1));

        assertEquals(files, files(session));
        assertEquals(incarnation, incarnationId(session));
        assertEquals(history, session.getHistory());
        assertEquals(HEAD, session.getMostRecentRevisionNumber());
        assertEquals("r4", label(writer), "pending changes must survive");
        writer.commit();
      }
      awaitIdle(session);
      try (StorageEngineWriter writer = session.beginStorageEngineWriter()) {
        final Map<String, String> files = files(session);
        assertRefusal(() -> writer.truncateTo(TARGET));
        assertEquals(files, files(session));
      }
    }
    Databases.clearGlobalCaches();
    try (Database<? extends ResourceSession<?, ?>> database = open(model);
        ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      assertEquals(HEAD + 1, session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= HEAD + 1; revision++) {
        assertEquals("r" + revision, labelAt(session, revision));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void aBackendWithoutMappingsTruncatesOnThatPlatform(final Model model) {
    MMStorage.mappedFilesCannotShrink = true;
    assertTruncates(model, StorageType.FILE_CHANNEL);
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void aMappedResourceTruncatesWhereThePlatformAllowsIt(final Model model) {
    assumeFalse(OS.isWindows(), "Windows does not shorten a mapped file");
    assertTruncates(model, StorageType.MEMORY_MAPPED);
  }

  private void assertTruncates(final Model model, final StorageType storage) {
    try (Database<? extends ResourceSession<?, ?>> database = create(model, storage);
        ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE);
        NodeReadOnlyTrx retained = session.beginNodeReadOnlyTrx(TARGET);
        NodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(TARGET);
      assertEquals(TARGET, session.getMostRecentRevisionNumber());
      assertEquals("r1", label(retained));
      writer.rollback();
    }
  }

  private static void assertRefusal(final Runnable truncation) {
    final UnsupportedOperationException refusal = assertThrows(UnsupportedOperationException.class, truncation::run);
    assertTrue(refusal.getMessage().contains("MEMORY_MAPPED"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("FILE_CHANNEL"), refusal.getMessage());
  }

  private Database<? extends ResourceSession<?, ?>> create(final Model model, final StorageType storage) {
    assertTrue(model == Model.JSON
        ? Databases.createJsonDatabase(new DatabaseConfiguration(path()))
        : Databases.createXmlDatabase(new DatabaseConfiguration(path())));
    final Database<? extends ResourceSession<?, ?>> database = open(model);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storage).build()));
    try (ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= HEAD; revision++) {
        try (NodeTrx writer = session.beginNodeTrx()) {
          change(writer, "r" + revision);
          writer.commit();
        }
      }
      awaitIdle(session);
    }
    return database;
  }

  private Database<? extends ResourceSession<?, ?>> open(final Model model) {
    final User user = new User("user", UUID.randomUUID());
    return model == Model.JSON
        ? Databases.openJsonDatabase(path(), user)
        : Databases.openXmlDatabase(path(), user);
  }

  private Path path() {
    return directory.resolve("database");
  }

  private static void awaitIdle(final ResourceSession<?, ?> session) {
    ((AbstractResourceSession<?, ?>) session).getNotifications().awaitIdle(Duration.ofSeconds(30));
  }

  private static void change(final NodeTrx writer, final String label) {
    writer.moveTo(0);
    if (writer instanceof JsonNodeTrx json) {
      if (json.moveToFirstChild()) {
        json.setStringValue(label);
      } else {
        json.insertStringValueAsFirstChild(label);
      }
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      if (xml.moveToFirstChild()) {
        xml.setName(new QNm(label));
      } else {
        xml.insertElementAsFirstChild(new QNm(label));
      }
    }
  }

  private static String label(final NodeReadOnlyTrx reader) {
    reader.moveTo(0);
    if (reader instanceof JsonNodeReadOnlyTrx json) {
      assertTrue(json.moveToFirstChild());
      return json.getValue();
    }
    final XmlNodeReadOnlyTrx xml = (XmlNodeReadOnlyTrx) reader;
    assertTrue(xml.moveToFirstChild());
    return xml.getName().getLocalName();
  }

  private static String labelAt(final ResourceSession<?, ?> session, final int revision) {
    try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return label(reader);
    }
  }

  private static String incarnationId(final ResourceSession<?, ?> session) throws IOException {
    return JsonParser.parseString(
        Files.readString(session.getResourceConfig().getResource().resolve("ressetting.obj")))
                     .getAsJsonObject()
                     .get("incarnationId")
                     .getAsString();
  }

  /** A digest of every file of the resource, by its path. */
  private static Map<String, String> files(final ResourceSession<?, ?> session) throws Exception {
    final Path resource = session.getResourceConfig().getResource();
    final List<Path> paths = new ArrayList<>();
    try (Stream<Path> walk = Files.walk(resource)) {
      walk.filter(Files::isRegularFile).forEach(paths::add);
    }
    final Map<String, String> digests = new TreeMap<>();
    for (final Path file : paths) {
      digests.put(resource.relativize(file).toString(),
          HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file))));
    }
    assertTrue(digests.size() > 2, digests::toString);
    return digests;
  }
}
