package io.sirix.transfer;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** What the tests of the export and the import share. */
final class TransferTestSupport {

  static final String RESOURCE = "resource";
  static final User ADA = new User("ada", UUID.fromString("00000000-0000-0000-0000-0000000000ad"));
  static final User BOB = new User("bob", UUID.fromString("00000000-0000-0000-0000-0000000000bb"));

  private TransferTestSupport() {}

  /** One step of a history: what a transaction does before it commits. */
  @FunctionalInterface
  interface Edit {
    void apply(JsonNodeTrx writer, JsonResourceSession session) throws IOException;
  }

  static ResourceConfiguration.Builder settings() {
    return ResourceConfiguration.newBuilder(RESOURCE);
  }

  /** Create a database with one resource, and commit each edit. */
  static Path write(final Path database, final ResourceConfiguration.Builder settings, final Edit... edits)
      throws IOException {
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    add(database, settings, edits);
    return database;
  }

  static void add(final Path database, final ResourceConfiguration.Builder settings, final Edit... edits)
      throws IOException {
    final ResourceConfiguration config = settings.build();
    try (var opened = Databases.openJsonDatabase(database, ADA)) {
      opened.createResource(config);
      try (var session = opened.beginResourceSession(config.getName()); var writer = session.beginNodeTrx()) {
        for (int i = 0; i < edits.length; i++) {
          edits[i].apply(writer, session);
          writer.commit("commit " + (i + 1));
        }
      }
    }
  }

  static Edit insert(final String json) {
    return (writer, _) -> {
      writer.moveToDocumentRoot();
      // Into the document when it is empty, otherwise in front of what its array holds.
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
    };
  }

  static byte[] export(final Path database) throws IOException {
    final var out = new ByteArrayOutputStream();
    try (var opened = Databases.openJsonDatabase(database)) {
      new HistoryExport(opened).allowPlaintext().write(out);
    }
    return out.toByteArray();
  }

  static List<TransferredResource> load(final byte[] export, final Path database) throws IOException {
    return new HistoryImport(new ByteArrayInputStream(export)).into(database);
  }

  static String message(final Throwable refusal) {
    return String.valueOf(refusal.getMessage());
  }

  static List<String> lines(final byte[] export) {
    return new String(export, StandardCharsets.UTF_8).lines().toList();
  }

  /** The lines as an export whose checks and end are right, whatever else was changed. */
  static byte[] sealed(final List<String> lines) {
    final var out = new ByteArrayOutputStream();
    final List<String> sealed = new ArrayList<>(lines.size());
    for (final String line : lines) {
      String next = line;
      for (final String kind : List.of("check", "end")) {
        if (line.startsWith("{\"" + kind + "\":")) {
          next = "{\"" + kind + "\":" + sealed.size() + ",\"sha256\":\"" + sha256(out.toByteArray()) + "\"}";
        }
      }
      sealed.add(next);
      out.writeBytes((next + "\n").getBytes(StandardCharsets.UTF_8));
    }
    return out.toByteArray();
  }

  static String sha256(final byte[] bytes) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (final NoSuchAlgorithmException e) {
      throw new AssertionError(e);
    }
  }

  static void delete(final Path directory) throws IOException {
    try (var paths = Files.walk(directory)) {
      for (final Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
      }
    }
  }
}
