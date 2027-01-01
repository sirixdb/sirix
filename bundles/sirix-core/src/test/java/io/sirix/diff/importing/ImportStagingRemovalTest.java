/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff.importing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * JAPI-310, rules 4 to 6: whatever fails beside the resource an import is for, its staged document
 * is given up, and a document that stays behind never hides a revision that is stored.
 */
final class ImportStagingRemovalTest {

  private static final String RESOURCE = "resource";

  private static final String STAGED = ".sirix-import-";

  @TempDir
  Path temporary;

  private Path database;

  /** An import stages below a resolved path; macOS links its temporary directory. */
  @BeforeEach
  void resolveLinks() throws IOException {
    database = temporary.toRealPath().resolve("database");
  }

  private enum Model {
    XML {
      @Override
      Database<? extends ResourceSession<?, ?>> create(final Path location) {
        Databases.createXmlDatabase(new DatabaseConfiguration(location));
        return Databases.openXmlDatabase(location);
      }

      @Override
      void store(final NodeTrx writer) {
        ((XmlNodeTrx) writer).insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a/>"));
      }

      @Override
      int importInto(final ResourceSession<?, ?> target, final boolean complete) throws Exception {
        final var document = XmlShredder.createStringReader(complete
            ? "<a><b/></a>"
            : "<a><b>");
        try {
          return new FMSEImport().importNewVersion((XmlResourceSession) target, document, null);
        } finally {
          document.close();
        }
      }
    },
    JSON {
      @Override
      Database<? extends ResourceSession<?, ?>> create(final Path location) {
        Databases.createJsonDatabase(new DatabaseConfiguration(location));
        return Databases.openJsonDatabase(location);
      }

      @Override
      void store(final NodeTrx writer) {
        ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
      }

      @Override
      int importInto(final ResourceSession<?, ?> target, final boolean complete) throws Exception {
        return new JsonFMSEImport().importNewVersion((JsonResourceSession) target, complete
            ? "[1,2]"
            : "[1,");
      }
    };

    abstract Database<? extends ResourceSession<?, ?>> create(Path location);

    abstract void store(NodeTrx writer);

    abstract int importInto(ResourceSession<?, ?> target, boolean complete) throws Exception;
  }

  @FunctionalInterface
  private interface Check {
    void on(ResourceSession<?, ?> target) throws Exception;
  }

  private void withTarget(final Model model, final Check check) throws Exception {
    try (final var open = model.create(database)) {
      assertTrue(open.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final ResourceSession<?, ?> target = open.beginResourceSession(RESOURCE)) {
        try (final NodeTrx writer = target.beginNodeTrx()) {
          model.store(writer);
        }
        check.on(target);
      }
    }
  }

  private List<Path> staged() {
    try (final Stream<Path> entries = Files.list(database)) {
      return entries.filter(entry -> entry.getFileName().toString().startsWith(STAGED)).toList();
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  /** The staged document is complete and open when the writer of the target is asked for. */
  @ParameterizedTest
  @EnumSource(Model.class)
  @Verifies("JAPI-310")
  void nothingStaysBehindWhenTheWriterOfTheTargetCannotOpen(final Model model) throws Exception {
    withTarget(model, target -> {
      try (final NodeTrx other = target.beginNodeTrx()) {
        assertThrows(RuntimeException.class, () -> model.importInto(target, true));
        assertEquals(List.of(), staged());
        assertFalse(other.isClosed());
      }
      assertEquals(1, target.getMostRecentRevisionNumber());
      assertEquals(2, model.importInto(target, true), "the next import");
      assertEquals(List.of(), staged());
    });
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @Verifies("JAPI-310")
  void nothingStaysBehindWhenTheDocumentBreaksOff(final Model model) throws Exception {
    withTarget(model, target -> {
      assertThrows(Exception.class, () -> model.importInto(target, false));
      assertEquals(List.of(), staged());
      assertEquals(1, target.getMostRecentRevisionNumber());
      assertEquals(2, model.importInto(target, true), "the next import");
    });
  }

  /** A directory that cannot be read beside the staged document makes its removal fail. */
  @ParameterizedTest
  @EnumSource(Model.class)
  @Verifies("JAPI-310")
  @Verifies("TXN-307")
  void aStoredRevisionIsAnsweredWhenTheStagedDocumentCannotBeRemoved(final Model model) throws Exception {
    final var closed = PosixFilePermissions.fromString("---------");
    final var open = PosixFilePermissions.fromString("rwx------");
    withTarget(model, target -> {
      assumeTrue(Files.getFileStore(database).supportsFileAttributeView("posix"));
      final ResourceAccessScope.Policy policy = new ResourceAccessScope.Policy() {
        @Override
        public void checkDatabase(final Path location, final boolean write) {
          // Everything is allowed here.
        }

        @Override
        public void checkResource(final Path location, final String resource, final boolean write) {
          // Everything is allowed here.
        }

        @Override
        public void checkWrite() {
          // Everything is allowed here.
        }

        @Override
        public void writerAdmitted(final NodeTrx writer) {
          try {
            final Path locked = Files.createDirectory(staged().getFirst().resolve("locked"));
            Files.setPosixFilePermissions(locked, closed);
            assumeTrue(!Files.isReadable(locked), "this user may read everything");
          } catch (final IOException failure) {
            throw new UncheckedIOException(failure);
          }
        }
      };

      final int revision = ResourceAccessScope.where(policy).call(() -> model.importInto(target, true));

      assertEquals(2, revision);
      assertEquals(2, target.getMostRecentRevisionNumber());
      assertFalse(target.hasRunningNodeWriteTrx());
      // The removal did fail, so the test reached what it is about.
      assertEquals(1, staged().size());
      Files.setPosixFilePermissions(staged().getFirst().resolve("locked"), open);
    });
  }
}
