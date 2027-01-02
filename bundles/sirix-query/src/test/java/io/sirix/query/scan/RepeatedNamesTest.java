/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.sdb.explain.QueryPlan;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** QRY-940: of two members of one name in one object, no route sees the second one. */
@Verifies("QRY-940")
@ParameterizedClass(name = "stored as rows: {0}")
@ValueSource(booleans = {false, true})
final class RepeatedNamesTest {

  @Parameter
  boolean asRows;

  private ForcedForms forms;

  private static final String NUMBERS = "[{\"a\":1,\"b\":3,\"a\":2},{\"a\":4,\"b\":5},{\"b\":6}]";
  private static final String TEXTS = "[{\"s\":\"x\",\"k\":1,\"s\":\"y\"},{\"s\":\"y\",\"k\":2}]";
  private static final String ARRAYS = "{\"d\":[{\"a\":1}],\"d\":[{\"a\":2},{\"a\":3}]}";

  private static final String LISTS = "[{\"d\":[1,2],\"d\":[3,4,5]},{\"d\":[4]}]";

  @TempDir
  Path directory;

  @BeforeEach
  void chooseForm() {
    forms = asRows
        ? ForcedForms.rows()
        : ForcedForms.slotted();
  }

  @AfterEach
  void leaveForm() {
    forms.close();
  }

  @ParameterizedTest(name = "{0}: {2}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      PATH | NUMBERS | D[].a               | 1 4
      NAME | NUMBERS | D[].a               | 1 4
      PATH | NUMBERS | count(D[].a)        | 2
      NAME | NUMBERS | count(D[].a)        | 2
      PATH | NUMBERS | sum(D[].a)          | 5
      NAME | NUMBERS | sum(D[].a)          | 5
      PATH | NUMBERS | D[0].a              | 1
      PATH | TEXTS   | D[].s               | "x" "y"
      NAME | TEXTS   | D[].s               | "x" "y"
      PATH | TEXTS   | count(D[0].s)       | 1
      PATH | LISTS   | D[].d[]             | 1 2 4
      NAME | LISTS   | D[].d[]             | 1 2 4
      PATH | LISTS   | D[].d[0]            | 1 4
      PATH | LISTS   | D[].d[-1]           | 2 4
      PATH | LISTS   | exists(D[0].d[2])   | false
      PATH | LISTS   | count(D[].d)        | 2
      """)
  @DisplayName("a lookup by path or name gives a repeated member once, the first one")
  void aLookupGivesTheFirstMember(final String index, final String document, final String query,
      final String expected) {
    create(document, index);
    check(index, query, expected);
  }

  @ParameterizedTest(name = "{0}: {2}")
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          none       | NUMBERS | sum(for $r in D[] return $r.a)                                             | 5
          none       | NUMBERS | avg(for $r in D[] return $r.a)                                             | 2.5
          none       | NUMBERS | count(for $r in D[] where $r.a eq 2 return $r)                             | 0
          none       | NUMBERS | sum(for $r in D[] where $r.a gt 0 return $r.b)                             | 8
          none       | TEXTS   | count(for $r in D[] where $r.s eq "y" return $r)                           | 1
          none       | TEXTS   | for $r in D[] let $k := $r.s group by $k return {"k":$k,"c":count($r)} | {"k":"x","c":1} {"k":"y","c":1}
          none       | ARRAYS  | sum(for $r in D.d[] return $r.a)                                           | 1
          none       | ARRAYS  | count(for $r in D.d[] where $r.a gt 1 return $r)                           | 0
          PROJECTION | NUMBERS | sum(for $r in D[] return $r.a)                                             | 5
          PROJECTION | NUMBERS | count(for $r in D[] where $r.a eq 2 return $r)                             | 0
          CAS        | NUMBERS | sum(for $r in D[] where $r.a eq 2 return $r.b)                             | 0
          CAS        | NUMBERS | sum(for $r in D[] where $r.a eq 4 return $r.b)                             | 5
          PATH       | ARRAYS  | D.d[].a                                                                    | 1
          NAME       | ARRAYS  | D.d[].a                                                                    | 1
          """)
  @DisplayName("no route sees a hidden member behind a name that is not the last, or in a scan of columns")
  void noRouteSeesAHiddenMember(final String index, final String document, final String query, final String expected) {
    create(document, index);
    check(null, query, expected);
  }

  @ParameterizedTest(name = "{0}, DeweyIDs: {1}")
  @CsvSource({"PATH, false", "PATH, true", "NAME, false", "NAME, true"})
  @DisplayName("the first member is the one in front in the document, however late it came")
  void aLaterMemberInFrontHidesTheOlderOne(final String index, final boolean deweyIDs) {
    create(NUMBERS, index, deweyIDs);
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      // In front of "a" in the second record, and a first "a" for the third one.
      for (int record = 1; record <= 2; record++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        for (int i = 0; i < record; i++) {
          writer.moveToRightSibling();
        }
        writer.insertObjectRecordAsFirstChild("a", new NumberValue(10 * record));
      }
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.remove();
      writer.commit();
    }
    check(index, "jn:doc('d','r',1)[].a", "1 4");
    check(index, "jn:doc('d','r',2)[].a", "1 10 20");
    check(index, "jn:doc('d','r',3)[].a", "2 10 20");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', textBlock = """
      count(D[].d[])                  | 3
      count(D[].d)                    | 2
      exists(D[0].d[2])               | false
      count(for $r in D[] return $r.d) | 2
      """)
  @DisplayName("a count without an index does not have the hidden member")
  void aCountWithoutAnIndex(final String query, final String expected) {
    create("LISTS", "none");
    check(null, query, expected);
  }

  /**
   * The executor joins the names of a chain with a slash, which a name and an empty name may look
   * like.
   */
  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      [{"v/w":1,"v/w":100},{"v/w":2}]                 | sum(for $r in D[] return $r."v/w")   | 3
      [{"":{"w":1,"w":100}},{"":{"w":2}}]             | sum(for $r in D[] return $r."".w)    | 3
      [{"":{"x":1},"":{"w":100}},{"":{"w":2}}]        | sum(for $r in D[] return $r."".w)    | 2
      [{"v":{"":1,"":100}},{"v":{"":2}}]              | sum(for $r in D[] return $r.v."")    | 3
      """)
  @DisplayName("a repeated name is seen with a slash in it and in a chain with an empty name")
  void aNameWithASlashAndAnEmptyName(final String document, final String query, final String expected) {
    create(document, "none");
    check(null, query, expected);
  }

  @Test
  @DisplayName("the elements of one array are no members, though they have one parent")
  void elementsAreNoMembers() {
    create("[{\"x\":[[1,2],[3]]}]", "PATH");
    check("PATH", "D[].x[][]", "1 2 3");
    check(null, "count(D[].x[][])", "3");
  }

  private void check(final @Nullable String index, final String query, final String expected) {
    final String text = query.replaceAll("\\bD\\b", "jn:doc('d','r')");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      if (index != null) {
        assertEquals(index, QueryPlan.explain(text, store, context.getNodeStore()).indexType(),
            "the index that serves");
      }
      assertEquals(expected, answer(new CompileChain(), context, text), "the scan");
      assertEquals(expected, answer(chain, context, text), "the route");
    }
  }

  private static String answer(final CompileChain chain, final SirixQueryContext context, final String query) {
    return String.join(" ", QryRows.unsortedTexts(new Query(chain, query).execute(context)));
  }

  private void create(final String document, final String index) {
    create(document, index, false);
  }

  private void create(final String document, final String index, final boolean deweyIDs) {
    final String json = switch (document) {
      case "NUMBERS" -> NUMBERS;
      case "TEXTS" -> TEXTS;
      case "ARRAYS" -> ARRAYS;
      case "LISTS" -> LISTS;
      default -> document;
    };
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").useDeweyIDs(deweyIDs).build());
      try (var session = database.beginResourceSession("r"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
        if (!index.equals("none")) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition(index)), writer);
        }
        writer.commit();
      }
    }
  }

  private static IndexDef definition(final String index) {
    return switch (index) {
      case "PATH" -> IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON);
      case "CAS" -> IndexDefs.createCASIdxDef(false, Type.INR, Set.of(parse("/[]/a", PathParser.Type.JSON)), 0,
          IndexDef.DbType.JSON);
      case "NAME" -> IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
      default -> IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
          List.of(parse("/[]/a", PathParser.Type.JSON), parse("/[]/b", PathParser.Type.JSON)),
          List.of(Type.LON, Type.LON), 0, IndexDef.DbType.JSON);
    };
  }
}
