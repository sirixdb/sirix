/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.WikipediaImport;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/**
 * A command-line importer whose commit cannot be made durable. It removes the database it created,
 * which settles the outcome (TXN-705 clause 5); if that fails, the outcome stays unknown.
 */
@Isolated
@Verifies("JAPI-311")
@Verifies("TXN-705")
final class UnknownOutcomeOfAnImporterTest {

  enum Tool {
    GSON("[1, 2]"), JACKSON("[1, 2]"), XML("<a><b/></a>"), WIKIPEDIA("<mediawiki/>");

    private final String input;

    Tool(final String input) {
      this.input = input;
    }

    void run(final Path source, final Path target) throws Exception {
      final String[] arguments = {source.toString(), target.toString()};
      switch (this) {
        case GSON -> JsonShredder.main(arguments);
        case JACKSON -> JacksonJsonShredder.main(arguments);
        case XML -> XmlShredder.main(arguments);
        case WIKIPEDIA -> WikipediaImport.main(arguments);
      }
    }
  }

  @TempDir
  Path directory;

  private ForceFaults faults;

  @BeforeEach
  void installFaults() throws IOException {
    faults = ForceFaults.install(directory.toRealPath());
  }

  @AfterEach
  void removeFaults() {
    faults.close();
  }

  @ParameterizedTest
  @EnumSource
  void aFailedBarrierLeavesTheTargetFreeAndNothingToResolve(final Tool tool) throws Exception {
    final Path source = Files.writeString(directory.resolve("input"), tool.input);
    int failed = 0;
    for (int barrier = 1;; barrier++) {
      final Path target = directory.resolve("target-" + barrier);
      final Exception failure = run(tool, source, target, barrier);
      if (!faults.fired()) {
        break;
      }
      if (failure == null) {
        continue; // the barrier came after the commit point
      }
      failed++;
      assertNull(CommitOutcomeUnknownException.findIn(failure), () -> "nothing is left to resolve: " + failure);
      Throwable root = failure;
      while (root.getCause() != null) {
        root = root.getCause();
      }
      assertInstanceOf(InjectedBarrierFailure.class, root);
      assertFalse(Files.exists(target), "the target is not free");

      faults.arm(0, Loss.KEPT);
      tool.run(source, target);
      assertTrue(Databases.existsDatabase(target));
    }
    assertTrue(failed > 0, "no barrier made the import fail");
  }

  @ParameterizedTest
  @EnumSource
  void aTargetThatCouldNotBeRemovedKeepsTheUnknownOutcome(final Tool tool) throws Exception {
    final Path source = Files.writeString(directory.resolve("input"), tool.input);
    int unknown = 0;
    for (int barrier = 1;; barrier++) {
      final Path target = directory.resolve("target-" + barrier);
      final Exception failure;
      try (MockedStatic<Databases> _ = mockStatic(Databases.class, invocation -> {
        if (invocation.getMethod().getName().equals("removeDatabase")) {
          throw new IllegalStateException("removal denied");
        }
        return invocation.callRealMethod();
      })) {
        failure = run(tool, source, target, barrier);
      }
      if (!faults.fired()) {
        break;
      }
      if (failure != null && CommitOutcomeUnknownException.findIn(failure) != null) {
        unknown++;
        assertTrue(Databases.existsDatabase(target));
      }
    }
    assertTrue(unknown > 0, "no barrier left the outcome unknown");
  }

  /** TXN-705 clause 5: settling keeps the complete original report for diagnostics. */
  @Test
  void aRemovedTargetRetainsTheOriginalFailureAsDetail() {
    final Path target = directory.resolve("target");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(target)));
    final IllegalStateException cause = new IllegalStateException("force failed");
    final CommitOutcomeUnknownException failure =
        new CommitOutcomeUnknownException("target", "resource", 1, Instant.EPOCH, false, cause);
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(target);

    final RuntimeException settled = ShredderTarget.discard(target, database, failure);

    assertSame(cause, settled.getCause());
    assertArrayEquals(new Throwable[] {failure}, settled.getSuppressed());
    assertNull(CommitOutcomeUnknownException.findIn(settled));
    assertFalse(Files.exists(target));
  }

  private Exception run(final Tool tool, final Path source, final Path target, final int barrier) {
    faults.arm(barrier, Loss.KEPT);
    try {
      tool.run(source, target);
      return null;
    } catch (final Exception failure) {
      return failure;
    }
  }
}
