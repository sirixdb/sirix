/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-711: how often the walk for new indexes asks whether the changed pages have to be written.
 */
@Verifies("TXN-711")
final class IndexBuilderQuestionsTest {

  /** An array and its elements. */
  private static final int NODES = 1 + 4;

  @TempDir
  Path directory;

  private int questions;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private static final class AtItsEnd implements JsonNodeVisitor, IndexBuildFinalizer {
    @Override
    public void finishIndexBuild(final Runnable flushIfDue) {
      flushIfDue.run();
    }
  }

  private static final class DuringTheWalk implements JsonNodeVisitor {
  }

  @Test
  @DisplayName("a builder that writes at its end only costs no question for each node")
  void onlyABuilderThatWritesDuringTheWalkIsAskedForEachNode() {
    assertEquals(2, questionsFor(new AtItsEnd(), new AtItsEnd()));
    assertEquals(NODES, questionsFor(new DuringTheWalk()));
    assertEquals(NODES + 1, questionsFor(new AtItsEnd(), new DuringTheWalk()));
    assertEquals(0, questionsFor());
  }

  private int questionsFor(final JsonNodeVisitor... builders) {
    final Set<JsonNodeVisitor> set = new LinkedHashSet<>(List.of(builders));
    final Path path = directory.resolve("database");
    Databases.removeDatabase(path);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    questions = 0;
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3,4]"), JsonNodeTrx.Commit.NO);
        wtx.commit();
        IndexBuilder.build(counting(wtx), set);
      }
    }
    return questions;
  }

  private JsonNodeTrx counting(final JsonNodeTrx wtx) {
    return (JsonNodeTrx) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonNodeTrx.class, InternalNodeTrx.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("flushChangedPagesInOperationIfDue")) {
            questions++;
          }
          try {
            return method.invoke(wtx, arguments);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }
}
