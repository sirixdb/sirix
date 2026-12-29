/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.WikipediaImport;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-308 for the command-line tools: none replaces the database at its target. */
final class TakenShredderTargetTest {

  enum Tool {
    GSON("[1, 2]", "[1, ") {
      @Override
      void run(final String... arguments) {
        JsonShredder.main(arguments);
      }
    },
    JACKSON("[1, 2]", "[1, ") {
      @Override
      void run(final String... arguments) {
        JacksonJsonShredder.main(arguments);
      }
    },
    XML("<a><b/></a>", "<a><b/>") {
      @Override
      void run(final String... arguments) throws Exception {
        XmlShredder.main(arguments);
      }
    },
    WIKIPEDIA("<mediawiki/>", "<mediawiki><page>") {
      @Override
      void run(final String... arguments) {
        WikipediaImport.main(arguments);
      }
    };

    private final String input;
    private final String malformed;

    Tool(final String input, final String malformed) {
      this.input = input;
      this.malformed = malformed;
    }

    abstract void run(String... arguments) throws Exception;
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-308")
  void anExistingTargetIsRefusedBeforeTheInputIsOpened(final Tool tool) {
    final Path target = directory.resolve("target");
    storeTwoRevisions(target);

    final SirixUsageException refusal = assertThrows(SirixUsageException.class,
        () -> tool.run(directory.resolve("no such input").toString(), target.toString()));

    final String message = String.valueOf(refusal.getMessage());
    assertTrue(message.contains(target + " already exists"), message);
    assertEquals("[1]", read(target, 1));
    assertEquals("[2,1]", read(target, 2));
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-308")
  void aFailedImportLeavesTheTargetFree(final Tool tool) throws Exception {
    final Path target = directory.resolve("target");
    final Path input = directory.resolve("input");

    assertThrows(Exception.class, () -> tool.run(input.toString(), target.toString()), "a missing input");
    assertFalse(Files.exists(target), "a missing input left a database behind");

    Files.writeString(input, tool.malformed);
    assertThrows(Exception.class, () -> tool.run(input.toString(), target.toString()), "a malformed input");
    assertFalse(Files.exists(target), "a malformed input left a database behind");

    Files.writeString(input, tool.input);
    tool.run(input.toString(), target.toString());
    assertTrue(Databases.existsDatabase(target));
  }

  @Test
  @Verifies("JAPI-308")
  void theFailureOfTheImportIsTheOneThatIsRaised() {
    final Path target = directory.resolve("target");
    final IOException failure = new IOException("the import failed");

    assertSame(failure, assertThrows(IOException.class, () -> ShredderTarget.fill(target,
        Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(target)), database -> {
          throw failure;
        })));

    assertFalse(Files.exists(target));
  }

  private static void storeTwoRevisions(final Path target) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(target)));
    try (var database = Databases.openJsonDatabase(target)) {
      database.createResource(ResourceConfiguration.newBuilder("shredded").build());
      try (var session = database.beginResourceSession("shredded"); var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.insertNumberValueAsFirstChild(2);
        wtx.commit();
      }
    }
  }

  private static String read(final Path target, final int revision) {
    try (var database = Databases.openJsonDatabase(target); var session = database.beginResourceSession("shredded")) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).build().call();
      return out.toString();
    }
  }
}
