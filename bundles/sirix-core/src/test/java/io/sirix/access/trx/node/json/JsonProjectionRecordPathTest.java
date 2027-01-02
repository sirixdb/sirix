package io.sirix.access.trx.node.json;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.JsonPathText;
import io.sirix.index.IndexType;
import io.sirix.index.Indexes;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.ProjectionIndexBuilder;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.node.NodeKind;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * The record path of a JSON projection ends in an array: what does not is refused before anything
 * is written, and what does has one row for each element of each array at that place, whatever else
 * the document holds there in some revision.
 */
@Verifies("TXN-914")
class JsonProjectionRecordPathTest {

  private static final String PROJECTION_BUILDER = "sirix.projection.builder";

  private static Path<QNm> json(final String path) {
    return JsonPathText.parse(path);
  }

  private static IndexDef definition(final String recordPath, final IndexDef.DbType dbType) {
    return IndexDefs.createProjectionIdxDef(json(recordPath), List.of(json(recordPath + "/v")), List.of(Type.LON), 0,
        dbType);
  }

  private static String refusal(final String path) {
    return "The record path '" + path + "' of a JSON projection index must end in an array, because the rows are the "
        + "elements of an array, for example '/[]' or '/records/[]'.";
  }

  @ParameterizedTest
  @ValueSource(strings = {"/a", "/a/b", "/[]/a", "/a/[]/b", "//a", "/a/[]/b/[]/c", "//a/[]/b"})
  void aDefinitionWhoseRecordPathDoesNotEndInAnArrayIsRefused(final String path) {
    final List<Path<QNm>> fields = List.of(json(path + "/v"));
    final List<Type> types = List.of(Type.LON);
    assertEquals(refusal(path), assertThrows(IllegalArgumentException.class,
        () -> IndexDefs.createProjectionIdxDef(json(path), fields, types, 0, IndexDef.DbType.JSON)).getMessage());
    assertEquals(refusal(path),
        assertThrows(IllegalArgumentException.class, () -> IndexDefs.createProjectionIdxDef(json(path), fields, types,
            0, IndexDef.DbType.JSON, new ProjectionSortedSpec(List.of(0)))).getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/", "/[]/", "/.\"\"/a", "/a", "/a/[]/b", "//a"})
  void aTextThatIsNoRecordPathIsRefused(final String text) {
    assertEquals(refusal(text),
        assertThrows(IllegalArgumentException.class, () -> IndexDefs.parseArrayRecordPath(text)).getMessage());
  }

  @Test
  void theDocumentRootIsNoRecordPath() {
    assertEquals(refusal(""),
        assertThrows(IllegalArgumentException.class, () -> IndexDefs.parseArrayRecordPath("")).getMessage());
    assertEquals(refusal(""),
        assertThrows(IllegalArgumentException.class, () -> IndexDefs.createProjectionIdxDef(new Path<>(),
            List.of(json("/v")), List.of(Type.LON), 0, IndexDef.DbType.JSON)).getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"/[]", "/a/[]", "/a/[]/b/[]", "/[]/[]", "//a/[]", "/a/b/c/[]", "/.\"\"/[]", "/[]/.\"\"/[]"})
  void aRecordPathThatEndsInAnArrayIsAccepted(final String path) {
    assertEquals(json(path), IndexDefs.parseArrayRecordPath(path));
    assertEquals(path, JsonPathText.print(definition(path, IndexDef.DbType.JSON).getProjectionRootPath()));
  }

  @Test
  void anXmlRecordPathSelectsElements() {
    final Path<QNm> path = Path.parse("/log/entry", PathParser.Type.XML);
    assertEquals(path, IndexDefs
                                .createProjectionIdxDef(path, List.of(Path.parse("/log/entry/v", PathParser.Type.XML)),
                                    List.of(Type.LON), 0, IndexDef.DbType.XML)
                                .getProjectionRootPath());
  }

  /** A catalogue with such a definition was not written by this engine: reading it is an error. */
  @Test
  void aCatalogueWithSuchADefinitionIsAnError() {
    final JsonIndexController controller = new JsonIndexController();
    controller.getIndexes().add(definition("/a/[]", IndexDef.DbType.JSON));
    final ByteArrayOutputStream serialized = new ByteArrayOutputStream();
    controller.serialize(serialized);
    final String catalogue = serialized.toString(StandardCharsets.UTF_8);
    assertEquals("/a/[]", read(catalogue).getProjectionRootPath().toString());
    final String damaged = catalogue.replace(">/a/[]<", ">/a<");
    assertFalse(damaged.equals(catalogue));
    final var refused = assertThrows(DocumentException.class, () -> read(damaged));
    assertTrue(refused.getMessage().contains(refusal("/a")), refused.getMessage());
    final String pathless = catalogue.replaceFirst("<path>/a/\\[\\]</path>", "");
    assertFalse(pathless.equals(catalogue), catalogue);
    assertThrows(DocumentException.class, () -> read(pathless));
  }

  private static IndexDef read(final String catalogue) {
    final Indexes indexes = new Indexes();
    indexes.init(IndexController.deserialize(new ByteArrayInputStream(catalogue.getBytes(StandardCharsets.UTF_8)))
                                .getFirstChild());
    final IndexDef definition = indexes.getIndexDef(0, IndexType.PROJECTION);
    assertNotNull(definition);
    return definition;
  }

  /**
   * A definition made for the other kind of database does not get past the rule either. The open
   * transaction keeps what it did before, and commits it without an index.
   */
  @Test
  void aTransactionThatIsGivenSuchADefinitionStaysAsItWas() throws Exception {
    final IndexDef definition = definition("/a", IndexDef.DbType.XML);
    withSession(VersioningType.SLIDING_SNAPSHOT, session -> {
      try (final var writer = session.beginNodeTrx()) {
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        assertEquals(refusal("/a"), assertThrows(IllegalArgumentException.class,
            () -> controller.createProjectionIndexAtLoadStart(definition, writer, -1)).getMessage());
        insert(writer, "{\"a\":{\"v\":1}}");
        assertEquals(refusal("/a"), assertThrows(IllegalArgumentException.class,
            () -> controller.createIndexes(Set.of(definition), writer)).getMessage());
        assertEquals(0, controller.getIndexes().getNrOfIndexDefsWithType(IndexType.PROJECTION));
        writer.commit();
      }
      assertEquals(1, session.getMostRecentRevisionNumber());
      assertNull(session.getRtxIndexController(1).getIndexes().getIndexDef(0, IndexType.PROJECTION));
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        assertEquals(List.of(), elements(reader, "/a/[]"));
        reader.moveToDocumentRoot();
        for (int level = 0; level < 3; level++) {
          assertTrue(reader.moveToFirstChild());
        }
        assertEquals(1, reader.getNumberValue().intValue());
      }
    });
  }

  /** Nested arrays, a root array and several arrays for one path, by both walks and by the load. */
  @ParameterizedTest
  @MethodSource("selections")
  void everyElementOfEverySelectedArrayIsARow(final String path, final String document) throws Exception {
    for (final Way way : Way.values()) {
      built(path, way, document, VersioningType.SLIDING_SNAPSHOT, session -> check(session, path, 1));
    }
  }

  private static Stream<Arguments> selections() {
    final String nested = "{\"a\":[{\"v\":1},2,{\"b\":[{\"v\":3},[4],{}],\"v\":5}],\"c\":[{\"v\":9}]}";
    final String repeated =
        "{\"a\":[{\"b\":[{\"v\":1}]},{\"b\":{\"v\":2}},{\"b\":[null,{\"v\":3}]}],\"b\":[{\"v\":4}]}";
    final String root = "[[{\"v\":1}],{\"v\":2,\"b\":[{\"v\":3}]},[],{\"c\":[{\"v\":4}]}]";
    final String object = "{\"a\":{\"b\":[{\"v\":1}],\"c\":[{\"v\":2}]}}";
    return Stream.concat(
        Stream.of("/[]", "/a/[]", "/a/[]/b/[]", "/[]/[]")
              .flatMap(path -> Stream.of(nested, repeated, root, object).map(document -> arguments(path, document))),
        Stream.of(arguments("//b/[]", nested), arguments("//b/[]", repeated), arguments("//b/[]", root),
            arguments("//b/[]", object), arguments("/[]//[]", root), arguments("/a//[]", object)));
  }

  /** The first element of a named array is an array, which has a path class of its own. */
  @ParameterizedTest
  @CsvSource(delimiter = ';',
      value = {"/a/[]; {\"a\":[[]]}", "/a/[]; {\"a\":[[{\"v\":1}],{\"v\":2},[3]]}",
          "/a/[]/b/[]; {\"a\":[{\"b\":[[{\"v\":1}],{\"v\":2}]},{\"b\":[[]]}]}", "/[]/a/[]; [{\"a\":[[],null]}]",
          "/[]/[]; [[[1]]]", "//b/[]; {\"a\":[[{\"b\":[[1],{\"v\":4}]}]]}"})
  void aNamedArrayThatStartsWithANestedArrayHasItsRows(final String path, final String document) throws Exception {
    for (final Way way : Way.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        built(path, way, document, versioning, session -> {
          check(session, path, 1);
          JsonNewVersion.store(session, "1");
          check(session, path, 2);
        });
        built(path, way, "{}", versioning, session -> {
          JsonNewVersion.store(session, document);
          check(session, path, 2);
        });
      }
    }
  }

  private enum Way {
    WALK, WALK_OVER_EVERY_NODE, LOAD
  }

  private static void built(final String path, final Way way, final String document, final VersioningType versioning,
      final SessionTask task) throws Exception {
    final String previous = System.getProperty(PROJECTION_BUILDER);
    if (way == Way.WALK_OVER_EVERY_NODE) {
      System.setProperty(PROJECTION_BUILDER, "generic");
    }
    try {
      withSession(versioning, session -> {
        try (final var writer = session.beginNodeTrx()) {
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          if (way == Way.LOAD) {
            controller.createProjectionIndexAtLoadStart(definition(path, IndexDef.DbType.JSON), writer, -1);
          }
          insert(writer, document);
          if (way != Way.LOAD) {
            controller.createIndexes(Set.of(definition(path, IndexDef.DbType.JSON)), writer);
          }
          writer.commit();
        }
        task.run(session);
      });
    } finally {
      if (previous == null) {
        System.clearProperty(PROJECTION_BUILDER);
      } else {
        System.setProperty(PROJECTION_BUILDER, previous);
      }
    }
  }

  /** An object, a scalar, {@code null} or nothing where the array was, and back again. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void whatIsNoArrayAtThePlaceHasNoRows(final VersioningType versioning) throws Exception {
    final List<String> places = List.of("[{\"v\":1},{\"v\":2}]", "{\"v\":7}", "[]", "\"text\"", "[{\"v\":3}]", "null",
        "[[{\"v\":4}],{\"v\":5}]", "{\"v\":[{\"v\":8}]}", "true", "[{\"v\":6}]");
    for (final String pattern : List.of("%s", "{\"a\":%s}", "{\"a\":[{\"b\":%s},{\"b\":[{\"v\":1}]}]}")) {
      final String path = pattern.equals("%s")
          ? "/[]"
          : pattern.contains("b")
              ? "/a/[]/b/[]"
              : "/a/[]";
      for (final Way way : List.of(Way.WALK, Way.LOAD)) {
        for (int first = 0; first < 2; first++) {
          final int start = first;
          built(path, way, pattern.formatted(places.get(first)), versioning, session -> {
            check(session, path, 1);
            int revision = 1;
            for (int next = start + 1; next < places.size(); next++) {
              JsonNewVersion.store(session, pattern.formatted(places.get(next)));
              check(session, path, ++revision);
            }
            for (int earlier = 1; earlier <= revision; earlier++) {
              check(session, path, earlier);
            }
          });
        }
      }
    }
  }

  @Provide
  Arbitrary<List<String>> histories() {
    final Arbitrary<String> first = documents(3).filter(text -> text.startsWith("[") || text.startsWith("{"));
    final Arbitrary<List<String>> later = documents(3).list().ofMaxSize(4);
    return Combinators.combine(first, later)
                      .as((start, rest) -> Stream.concat(Stream.of(start), rest.stream()).toList());
  }

  private static Arbitrary<String> documents(final int depth) {
    final Arbitrary<String> leaves = Arbitraries.of("1", "2", "null", "true", "\"t\"", "[]", "{}");
    if (depth == 0) {
      return leaves;
    }
    final Arbitrary<String> below = documents(depth - 1);
    final Arbitrary<String> arrays = below.list().ofMaxSize(3).map(values -> "[" + String.join(",", values) + "]");
    final Arbitrary<String> objects = Arbitraries.subsetOf("a", "b", "v").flatMap(names -> {
      final List<Arbitrary<String>> members = new ArrayList<>();
      names.stream().sorted().forEach(name -> members.add(below.map(value -> "\"" + name + "\":" + value)));
      return Combinators.combine(members).as(values -> "{" + String.join(",", values) + "}");
    });
    return Arbitraries.frequencyOf(Tuple.of(1, leaves), Tuple.of(4, arrays), Tuple.of(4, objects));
  }

  @Tag("benchmark")
  @Property(tries = 150, seed = "42")
  void randomHistoriesHaveTheRowsOfTheDocument(@ForAll("histories") final List<String> versions,
      @ForAll final VersioningType versioning, @ForAll final Way way) throws Exception {
    for (final String path : List.of("/[]", "/a/[]", "/a/[]/b/[]", "/[]/a/[]")) {
      built(path, way, versions.getFirst(), versioning, session -> {
        for (int next = 1; next < versions.size(); next++) {
          JsonNewVersion.store(session, versions.get(next));
        }
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          check(session, path, revision);
        }
      });
    }
  }

  /** Documents with arrays of records, all named {@code c}, at any depth and none within another. */
  @Provide
  Arbitrary<String> scattered() {
    return scattered(4).filter(text -> text.startsWith("[") || text.startsWith("{"));
  }

  private static Arbitrary<String> scattered(final int depth) {
    final Arbitrary<String> records = Arbitraries.of("[]", "[{\"v\":1}]", "[2,{\"v\":3},[{\"v\":4}],null]", "{\"v\":5}",
        "6", "[{\"v\":7},{\"v\":8}]");
    if (depth == 0) {
      return Arbitraries.of("1", "{}", "[]", "{\"v\":9}");
    }
    final Arbitrary<String> below = scattered(depth - 1);
    return Arbitraries.oneOf(below.list().ofMaxSize(3).map(values -> "[" + String.join(",", values) + "]"),
        Combinators.combine(below, records, below)
                   .as((first, c, last) -> "{\"a\":" + first + ",\"c\":" + c + ",\"b\":" + last + "}"),
        below.map(value -> "{\"a\":" + value + "}"));
  }

  @Tag("benchmark")
  @Property(tries = 200, seed = "43")
  void everyArrayOfADescendantPathIsFound(@ForAll("scattered") final String document, @ForAll final Way way)
      throws Exception {
    built("//c/[]", way, document, VersioningType.SLIDING_SNAPSHOT, session -> check(session, "//c/[]", 1));
  }

  /** The rows of the index, and of one built anew, against the elements that the document has. */
  private static void check(final JsonResourceSession session, final String path, final int revision) {
    final IndexDef definition = definition(path, IndexDef.DbType.JSON);
    final List<Row> expected;
    final List<Row> anew = new ArrayList<>();
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      expected = elements(reader, path);
      reader.moveToDocumentRoot();
      try (final var summary = session.openPathSummary(revision)) {
        new ProjectionIndexBuilder(definition, summary,
            leaf -> rows(ProjectionIndexRowGroupPage.deserialize(leaf), anew)).build(reader);
      }
    }
    ProjectionIndexCatalog.clearCache();
    final var handle = ProjectionIndexCatalog.load(session, revision, definition);
    assertNotNull(handle, path + " at revision " + revision);
    final List<Row> stored = new ArrayList<>();
    if (handle.rowGroupCount() > 0) {
      for (final byte[] payload : handle.rowGroupPayloads(
          ProjectionIndexCatalog.rowGroupMaterializer(session, revision, 0, handle.rowGroupCount()))) {
        rows(ProjectionIndexRowGroupPage.deserialize(payload), stored);
      }
    }
    assertEquals(expected, stored, path + " at revision " + revision);
    assertEquals(expected, anew, path + " built anew at revision " + revision);
  }

  /** An element and its field {@code v}: a number, or {@code null} where it has none that is one. */
  private record Row(long key, Long value) {
  }

  private static void rows(final ProjectionIndexRowGroupPage page, final List<Row> rows) {
    for (int row = 0; row < page.getRowCount(); row++) {
      final boolean number =
          (page.presenceColumnBits(0)[row >>> 6] >>> (row & 63) & 1L) != 0 && page.numericColumn(0)[row] != 0;
      rows.add(new Row(page.recordKeys()[row], number
          ? page.numericColumn(0)[row]
          : null));
    }
  }

  /** The model: walks the document and writes down the path of each node by itself. */
  private static List<Row> elements(final JsonNodeReadOnlyTrx reader, final String path) {
    final Pattern wanted = Pattern.compile(("\\Q" + path + "\\E").replace("//", "\\E/(?:.*/)?\\Q"));
    final List<Row> rows = new ArrayList<>();
    reader.moveToDocumentRoot();
    if (reader.moveToFirstChild()) {
      collect(reader, "", wanted, rows);
    }
    return rows;
  }

  private static void collect(final JsonNodeReadOnlyTrx reader, final String path, final Pattern wanted,
      final List<Row> rows) {
    final long key = reader.getNodeKey();
    final NodeKind kind = reader.getKind();
    String own = path;
    if (reader.isObjectKey()) {
      own += "/" + reader.getName().getLocalName();
    }
    final boolean array = kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
    if (array) {
      own += "/[]";
    }
    final boolean selected = array && wanted.matcher(own).matches();
    if (reader.moveToFirstChild()) {
      do {
        if (selected) {
          rows.add(new Row(reader.getNodeKey(), number(reader)));
        }
        collect(reader, own, wanted, rows);
      } while (reader.moveToRightSibling());
      reader.moveTo(key);
    }
  }

  private static Long number(final JsonNodeReadOnlyTrx reader) {
    final long key = reader.getNodeKey();
    Long number = null;
    if (reader.getKind() == NodeKind.OBJECT && reader.moveToFirstChild()) {
      do {
        if ("v".equals(reader.getName().getLocalName()) && reader.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
          number = reader.getNumberValue().longValue();
        }
      } while (reader.moveToRightSibling());
    }
    reader.moveTo(key);
    return number;
  }

  private static void insert(final JsonNodeTrx writer, final String document) {
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
  }

  private interface SessionTask {
    void run(JsonResourceSession session) throws Exception;
  }

  private static void withSession(final VersioningType versioning, final SessionTask task) throws Exception {
    final var directory = Files.createTempDirectory("projection-record-path");
    try {
      final var path = directory.resolve("database");
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(
            ResourceConfiguration.newBuilder("resource").buildPathSummary(true).versioningApproach(versioning).build());
        try (final JsonResourceSession session = database.beginResourceSession("resource")) {
          task.run(session);
        }
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }
}
