/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.function.json.JSONFun;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.JsonPathText;
import io.sirix.query.compiler.XQExt;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-940, small documents: the paths of a document with fewer nodes than the minimum are scanned.
 */
@Verifies("QRY-940")
final class MinimumDocumentSizeTest {

  @TempDir
  Path directory;

  /**
   * The document has seven nodes below its document node: the array, three objects and three members.
   */
  @ParameterizedTest(name = "minimum {0}: index {1}")
  @CsvSource({"0, true", "7, true", "8, false"})
  @DisplayName("a path over a document below the minimum is scanned, one over a document of that size is not")
  void aPathOverASmallDocumentIsScanned(final int minimum, final boolean index) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2},{\"a\":1}]"),
            JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(wtx.getRevisionNumber())
               .createIndexes(
                   Set.of(IndexDefs.createPathIdxDef(Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON)),
                   wtx);
        wtx.commit();
      }
    }
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST query = new AST(XQ.SequenceExpr);
      query.addChild(membersOfAllElements());
      new JsonPathStep(store, minimum).walk(query);
      assertEquals(index
          ? XQExt.IndexExpr
          : XQ.DerefExpr, query.getChild(0).getType());
    }
  }

  /** {@code jn:doc('d','r')[].a} */
  private static AST membersOfAllElements() {
    final AST document = new AST(XQ.FunctionCall, new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "doc"));
    document.addChild(new AST(XQ.Str, new Str("d")));
    document.addChild(new AST(XQ.Str, new Str("r")));
    final AST elements = new AST(XQ.ArrayAccess);
    elements.addChild(document);
    elements.addChild(new AST(XQ.SequenceExpr));
    final AST members = new AST(XQ.DerefExpr);
    members.addChild(elements);
    members.addChild(new AST(XQ.Str, new Str("a")));
    return members;
  }
}
