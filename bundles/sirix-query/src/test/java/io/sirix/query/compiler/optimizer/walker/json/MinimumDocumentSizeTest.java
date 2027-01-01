/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.JsonPathText;
import io.sirix.query.compiler.XQExt;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * QRY-940, small documents: a document with fewer nodes than the minimum is scanned, whatever its
 * indexes could answer.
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
    create(IndexDefs.createPathIdxDef(Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST query = new AST(XQ.SequenceExpr);
      query.addChild(membersOfAllElements("r"));
      new JsonPathStep(store, minimum).walk(query);
      assertEquals(index
          ? XQExt.IndexExpr
          : XQ.DerefExpr, query.getChild(0).getType());
    }
  }

  @ParameterizedTest(name = "minimum {0}: index {1}")
  @CsvSource({"0, true", "7, true", "8, false"})
  @DisplayName("so is an equality with a whole number over all elements of an array")
  void anEqualityOverASmallDocumentIsScanned(final int minimum, final boolean index) {
    create(IndexDefs.createCASIdxDef(false, Type.INR, Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST query = new AST(XQ.SequenceExpr);
      query.addChild(elementsWithAnEqualMember("r"));
      new JsonCASSourceStep(store, minimum).walk(query);
      assertEquals(index
          ? XQExt.IndexExpr
          : XQ.ArrayAccess, query.getChild(0).getChild(0).getType());
    }
  }

  @Test
  @DisplayName("a small document is scanned, and the larger one that gives its revision is looked up")
  void aPathInsideOfAScanKeepsItsIndex() {
    create(IndexDefs.createPathIdxDef(Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST query = new AST(XQ.SequenceExpr);
      final AST path = membersOfAllElements("small");
      query.addChild(path);
      path.getChild(0).getChild(0).addChild(membersOfAllElements("r"));
      new JsonPathStep(store, 7).walk(query);
      final AST scan = query.getChild(0);
      assertEquals(XQ.DerefExpr, scan.getType());
      assertEquals(XQExt.IndexExpr, scan.getChild(0).getChild(0).getChild(2).getType());
    }
  }

  @Test
  @DisplayName("also where the revision is a member of a variable, which the scan reads again and again")
  void aRevisionFromAVariableKeepsItsIndex() {
    create(IndexDefs.createPathIdxDef(Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final QNm name = new QNm("records");
      final AST variable = new AST(XQ.TypedVariableBinding);
      variable.addChild(new AST(XQ.Variable, name));
      final AST revision = new AST(XQ.DerefExpr);
      revision.addChild(new AST(XQ.VariableRef, name));
      revision.addChild(new AST(XQ.Str, new Str("a")));
      final AST path = membersOfAllElements("small");
      path.getChild(0).getChild(0).addChild(revision);
      final AST let = new AST(XQ.LetBind);
      let.addChild(variable);
      let.addChild(allElements("r"));
      let.addChild(path);
      final AST query = new AST(XQ.SequenceExpr);
      query.addChild(let);
      new JsonPathStep(store, 7).walk(query);
      final AST scan = query.getChild(0).getChild(2);
      assertEquals(XQ.DerefExpr, scan.getType());
      assertEquals(XQExt.IndexExpr, scan.getChild(0).getChild(0).getChild(2).getType());
    }
  }

  @Test
  @DisplayName("a loop over the larger document keeps its index inside of a loop over the small one")
  void aLoopInsideOfAScanKeepsItsIndex() {
    create(IndexDefs.createCASIdxDef(false, Type.INR, Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST inner = loopOverAnEqualMember("r", "inner", new AST(XQ.End));
      final AST outer = loopOverAnEqualMember("small", "outer", inner);
      final AST query = new AST(XQ.PipeExpr);
      query.addChild(outer);
      new JsonCASSourceStep(store, 7).walk(query);
      assertEquals(XQ.ArrayAccess, query.getChild(0).getChild(1).getType());
      assertEquals(XQExt.IndexExpr, query.getChild(0).getChild(2).getChild(1).getChild(1).getType());
    }
  }

  @Test
  @DisplayName("without a minimum nobody asks a document for its size")
  void withoutAMinimumNothingIsRead() {
    final JsonResourceSession session = mock(JsonResourceSession.class);
    assertFalse(AbstractJsonPathWalker.isSmallerThan(0, session, 1));
    verifyNoInteractions(session);
  }

  @Test
  @DisplayName("so is an equality over its elements")
  void anEqualityInsideOfAScanKeepsItsIndex() {
    create(IndexDefs.createCASIdxDef(false, Type.INR, Set.of(JsonPathText.parse("/[]/a")), 0, IndexDef.DbType.JSON));
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final AST query = new AST(XQ.SequenceExpr);
      final AST filter = elementsWithAnEqualMember("small");
      query.addChild(filter);
      filter.getChild(0).getChild(0).addChild(elementsWithAnEqualMember("r"));
      new JsonCASSourceStep(store, 7).walk(query);
      final AST scan = query.getChild(0).getChild(0);
      assertEquals(XQ.ArrayAccess, scan.getType());
      assertEquals(XQExt.IndexExpr, scan.getChild(0).getChild(2).getChild(0).getType());
    }
  }

  /** Three records in {@code r} and one in {@code small}, and the same index for both. */
  private void create(final IndexDef definition) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      create(database, "r", "[{\"a\":1},{\"a\":2},{\"a\":1}]", definition);
      create(database, "small", "[{\"a\":1}]", definition);
    }
  }

  private static void create(final Database<JsonResourceSession> database, final String resource, final String document,
      final IndexDef definition) {
    database.createResource(ResourceConfiguration.newBuilder(resource).build());
    try (final var session = database.beginResourceSession(resource); final var wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(definition), wtx);
      wtx.commit();
    }
  }

  /**
   * {@code for $variable in jn:doc('d',resource)[] where $variable.a eq 1}, and what comes behind it.
   */
  private static AST loopOverAnEqualMember(final String resource, final String variable, final AST next) {
    final QNm name = new QNm(variable);
    final AST binding = new AST(XQ.TypedVariableBinding);
    binding.addChild(new AST(XQ.Variable, name));
    final AST selection = new AST(XQ.Selection);
    selection.addChild(memberEqualsOne(new AST(XQ.VariableRef, name)));
    selection.addChild(next);
    final AST loop = new AST(XQ.ForBind);
    loop.addChild(binding);
    loop.addChild(allElements(resource));
    loop.addChild(selection);
    return loop;
  }

  /** {@code object.a eq 1} */
  private static AST memberEqualsOne(final AST object) {
    final AST member = new AST(XQ.DerefExpr);
    member.addChild(object);
    member.addChild(new AST(XQ.QNm, new QNm("a")));
    final AST comparison = new AST(XQ.ComparisonExpr);
    comparison.addChild(new AST(XQ.ValueCompEQ));
    comparison.addChild(member);
    comparison.addChild(new AST(XQ.Int, new Int32(1)));
    return comparison;
  }

  /** {@code jn:doc('d',resource)[][?$$.a eq 1]} */
  private static AST elementsWithAnEqualMember(final String resource) {
    final AST predicate = new AST(XQ.Predicate);
    predicate.addChild(memberEqualsOne(new AST(XQ.ContextItemExpr)));
    final AST filter = new AST(XQ.FilterExpr);
    filter.addChild(allElements(resource));
    filter.addChild(predicate);
    return filter;
  }

  /** {@code jn:doc('d',resource)[].a} */
  private static AST membersOfAllElements(final String resource) {
    final AST members = new AST(XQ.DerefExpr);
    members.addChild(allElements(resource));
    members.addChild(new AST(XQ.Str, new Str("a")));
    return members;
  }

  /** {@code jn:doc('d',resource)[]} */
  private static AST allElements(final String resource) {
    final AST document = new AST(XQ.FunctionCall, new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "doc"));
    document.addChild(new AST(XQ.Str, new Str("d")));
    document.addChild(new AST(XQ.Str, new Str(resource)));
    final AST elements = new AST(XQ.ArrayAccess);
    elements.addChild(document);
    elements.addChild(new AST(XQ.SequenceExpr));
    return elements;
  }
}
