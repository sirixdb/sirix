package io.sirix.transfer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.message;
import static io.sirix.transfer.TransferTestSupport.sealed;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The definitions of secondary indexes are carried, and their content is built again (FMT-604). */
@Verifies("FMT-604")
class TransferredIndexesConformanceTest {

  private static final String RECORDS = """
      [{"g":1,"n":10,"t":"x","lo":"2020-01-01T00:00:00Z","hi":"2021-01-01T00:00:00Z"},
       {"g":2,"n":20,"t":"y","lo":"2020-06-01T00:00:00Z","hi":"2022-01-01T00:00:00Z"},
       {"g":1,"n":-5,"t":"x","lo":"2023-01-01T00:00:00Z","hi":"2024-01-01T00:00:00Z"}]
      """;

  private static final TransferTestSupport.Edit MORE = (writer, _) -> {
    writer.moveTo(1);
    writer.insertSubtreeAsLastChild(
        JsonShredder.createStringReader(
            "{\"g\":3,\"n\":7,\"t\":\"z\",\"lo\":\"2020-03-01T00:00:00Z\",\"hi\":\"2023-06-01T00:00:00Z\"}"),
        JsonNodeTrx.Commit.NO);
  };

  /** The second record goes, and the first one gets another number and another text. */
  private static final TransferTestSupport.Edit CHANGE = (writer, _) -> {
    writer.moveTo(8);
    writer.remove();
    writer.moveTo(4);
    writer.setNumberValue(11);
    writer.moveTo(5);
    writer.setStringValue("changed");
  };

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private static ResourceConfiguration.Builder records() {
    return settings().validTimePaths("lo", "hi").buildPathStatistics(true).storeDiffs(false);
  }

  private static io.brackit.query.util.path.Path<QNm> field(final String name) {
    return parse("/[]/" + name, PathParser.Type.JSON);
  }

  private static IndexDef projection(final int id) {
    return IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
        List.of(field("g"), field("n"), field("t"), field("lo"), field("hi")),
        List.of(Type.LON, Type.LON, Type.STR, Type.STR, Type.STR), id, IndexDef.DbType.JSON);
  }

  private static IndexDef projection(final int id, final io.brackit.query.util.path.Path<QNm> field, final Type type) {
    return IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON), List.of(field), List.of(type), id,
        IndexDef.DbType.JSON);
  }

  private static IndexDef validTime() {
    return IndexDefs.createValidTimeIdxDef(Set.of(field("lo"), field("hi")), 0, IndexDef.DbType.JSON);
  }

  private static List<IndexDef> everyKind() {
    return List.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
        IndexDefs.createPathIdxDef(Set.of(field("n")), 0, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(field("t")), 0, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.LON, Set.of(field("n")), 1, IndexDef.DbType.JSON), projection(0),
        validTime());
  }

  private static TransferTestSupport.Edit create(final IndexDef... definitions) {
    return (writer, session) -> session.getWtxIndexController(writer.getRevisionNumber())
                                       .createIndexes(Set.of(definitions), writer);
  }

  private static TransferTestSupport.Edit drop(final IndexType type, final int id) {
    return (writer, session) -> {
      final var controller = session.getWtxIndexController(writer.getRevisionNumber());
      controller.dropIndexes(Set.of(controller.getIndexes().getIndexDef(id, type)), writer);
    };
  }

  private static TransferTestSupport.Edit both(final TransferTestSupport.Edit... edits) {
    return (writer, session) -> {
      for (final TransferTestSupport.Edit edit : edits) {
        edit.apply(writer, session);
      }
    };
  }

  private void assertTransferred(final Path source) throws IOException {
    final byte[] export = export(source);
    final Path copy = directory.resolve("copy");
    load(export, copy);
    Databases.clearGlobalCaches();
    try (var from = Databases.openJsonDatabase(source);
        var to = Databases.openJsonDatabase(copy);
        var expected = from.beginResourceSession(RESOURCE);
        var actual = to.beginResourceSession(RESOURCE)) {
      SameAnswers.assertSame(expected, actual);
    }
    assertArrayEquals(export, export(copy));
  }

  @Test
  void indexesOfEveryKindCreatedWithTheContentAreMaintained() throws IOException {
    assertTransferred(write(directory.resolve("source"), records(),
        both(insert(RECORDS), create(everyKind().toArray(IndexDef[]::new))), MORE, CHANGE,
        (writer, _) -> writer.revertTo(2), MORE));
  }

  @Test
  void indexesOfEveryKindCreatedOnAnEmptyDocumentAreMaintained() throws IOException {
    final IndexDef[] others = everyKind().stream()
                                         .filter(definition -> definition.getType() != IndexType.PROJECTION)
                                         .toArray(IndexDef[]::new);
    // A projection needs its records, so it is declared where they are loaded.
    assertTransferred(write(directory.resolve("source"), records(), create(others),
        both(
            (writer,
                session) -> ((JsonIndexController) session.getWtxIndexController(
                    writer.getRevisionNumber())).createProjectionIndexesAtLoadStart(Set.of(projection(0)), writer),
            insert(RECORDS)),
        MORE, CHANGE));
  }

  @Test
  void indexesCreatedAndDroppedLaterExistInTheirRevisionsOnly() throws IOException {
    for (final IndexDef definition : everyKind()) {
      final Path source =
          write(directory.resolve("source-" + definition.getType() + definition.getID()), records(), insert(RECORDS),
              both(MORE, create(definition)), CHANGE, drop(definition.getType(), definition.getID()), MORE);
      assertTransferred(source);
      try (var database = Databases.openJsonDatabase(directory.resolve("copy"));
          var session = database.beginResourceSession(RESOURCE)) {
        final int[] expected = {0, 0, 1, 1, 0, 0};
        for (int revision = 0; revision < expected.length; revision++) {
          assertEquals(expected[revision], session.getRtxIndexController(revision).getIndexes().getIndexDefs().size(),
              definition.getType() + " in revision " + revision);
        }
      }
      TransferTestSupport.delete(directory.resolve("copy"));
    }
  }

  /**
   * A numeric index says whether it holds every value of its fields. It says so of all that its
   * transactions met, also of values that were gone before the commit.
   */
  @Test
  void aNumericIndexIsAsCompleteInTheCopyAsInItsSource() throws IOException {
    final IndexDef numbers = IndexDefs.createCASIdxDef(false, Type.LON, Set.of(field("n")), 0, IndexDef.DbType.JSON);
    for (final String value : List.of("1.5", "\"text\"")) {
      final TransferTestSupport.Edit add = addNumber(value);
      final TransferTestSupport.Edit remove = (writer, _) -> {
        writer.moveTo(1);
        writer.moveToFirstChild();
        writer.remove();
      };
      final Path source = write(directory.resolve("source-" + value.length()), records(), insert(RECORDS),
          create(numbers), add, remove, (writer, _) -> writer.revertTo(2), both(add, remove), MORE);
      try (var database = Databases.openJsonDatabase(source); var session = database.beginResourceSession(RESOURCE)) {
        final var complete = new ArrayList<Boolean>();
        for (int revision = 2; revision <= 7; revision++) {
          complete.add(session.getRtxIndexController(revision)
                              .getIndexes()
                              .getIndexDef(0, IndexType.CAS)
                              .hasCompleteNumericCoverage());
        }
        assertEquals(List.of(true, false, false, true, false, false), complete, "test setup for " + value);
      }
      assertTransferred(source);
      TransferTestSupport.delete(directory.resolve("copy"));
    }
  }

  private static TransferTestSupport.Edit addNumber(final String value) {
    return (writer, _) -> {
      writer.moveTo(1);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"n\":" + value + "}"), JsonNodeTrx.Commit.NO);
    };
  }

  /** The revert leads from an index that met a text to the one that met a fraction only. */
  @Test
  void aRevertGivesANumericIndexTheStatementOfItsRevisionBack() throws IOException {
    final IndexDef numbers = IndexDefs.createCASIdxDef(false, Type.LON, Set.of(field("n")), 0, IndexDef.DbType.JSON);
    final Path source = write(directory.resolve("source"), records(), insert(RECORDS), create(numbers),
        addNumber("1.5"), addNumber("\"text\""), (writer, _) -> writer.revertTo(3), MORE);
    try (var database = Databases.openJsonDatabase(source); var session = database.beginResourceSession(RESOURCE)) {
      final var numeric = new ArrayList<Boolean>();
      for (int revision = 2; revision <= 6; revision++) {
        final IndexDef index = session.getRtxIndexController(revision).getIndexes().getIndexDef(0, IndexType.CAS);
        numeric.add(index.hasNumericValuesOnly());
        assertEquals(revision == 2, index.hasCompleteNumericCoverage(), "test setup");
      }
      assertEquals(List.of(true, true, false, true, true), numeric, "test setup");
    }

    assertTransferred(source);
  }

  @Test
  void anIdFreedByARevertIsUsedForAnotherDefinition() throws IOException {
    for (final List<IndexDef> pair : List.of(
        List.of(IndexDefs.createPathIdxDef(Set.of(field("n")), 0, IndexDef.DbType.JSON),
            IndexDefs.createPathIdxDef(Set.of(field("t")), 0, IndexDef.DbType.JSON)),
        List.of(IndexDefs.createCASIdxDef(false, Type.LON, Set.of(field("n")), 0, IndexDef.DbType.JSON),
            IndexDefs.createCASIdxDef(false, Type.STR, Set.of(field("t")), 0, IndexDef.DbType.JSON)),
        List.of(IndexDefs.createSelectiveNameIdxDef(Set.of(new QNm("n")), 0, IndexDef.DbType.JSON),
            IndexDefs.createSelectiveNameIdxDef(Set.of(new QNm("t")), 0, IndexDef.DbType.JSON)),
        List.of(projection(0), projection(0, field("t"), Type.STR)), List.of(validTime(), validTime()))) {
      assertTransferred(write(directory.resolve("source-" + pair.getFirst().getType()), records(), insert(RECORDS),
          create(pair.getFirst()), MORE, (writer, _) -> writer.revertTo(1), create(pair.getLast()), MORE, CHANGE));
      TransferTestSupport.delete(directory.resolve("copy"));
    }
  }

  @Test
  void aTemporalAggregateIsDeclaredAndItsResourceIsBuiltAgain() throws IOException {
    final Path source =
        write(directory.resolve("source"), records(), both(insert(RECORDS), create(projection(0)), declareAggregate()),
            MORE, CHANGE, drop(IndexType.TEMPORAL_AGGREGATE, 0), MORE);
    final byte[] export = export(source);
    assertFalse(lines(export).stream().anyMatch(line -> line.startsWith("{\"resource\":\"" + RESOURCE + "$")),
        "the internal resource is not exported");
    assertTransferred(source);
    final Path copy = directory.resolve("copy");
    try (var database = Databases.openJsonDatabase(copy); var session = database.beginResourceSession(RESOURCE)) {
      DerivedIndexTestSupport.await(session);
    }
    assertTrue(Files.isDirectory(copy.resolve("resources").resolve(RESOURCE + DerivedIndexMaintainer.SUFFIX)));
    assertArrayEquals(export, export(copy));
  }

  private static TransferTestSupport.Edit declareAggregate() {
    return (writer, session) -> TemporalAggregateDeclarations.declare(
        (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber()), writer, "/[]", List.of("g"),
        List.of("count(*)", "sum(n)"));
  }

  @Test
  void definitionsThatAreNotValidAreRefused() throws IOException {
    final Path source = write(directory.resolve("source"), records(),
        both(insert(RECORDS), create(IndexDefs.createPathIdxDef(Set.of(field("n")), 0, IndexDef.DbType.JSON))));
    final List<String> lines = lines(export(source));
    int line = 0;
    while (!lines.get(line).startsWith("{\"indexes\"")) {
      line++;
    }
    final String valid = lines.get(line).substring("{\"indexes\":[\"".length(), lines.get(line).length() - 3);
    for (final String definitions : List.of("\"" + valid.replace("PATH", "ROAD") + "\"",
        "\"" + valid.substring(0, valid.length() - 3) + "\"", "\"\"", "\"<other/>\"",
        "\"" + valid + "\",\"" + valid + "\"", "\"" + valid + valid + "\"",
        "\"<!DOCTYPE x [<!ENTITY y SYSTEM 'file:///etc/hostname'>]>" + valid + "\"",
        "\"</indexes>" + valid + "<indexes>\"")) {
      final List<String> changed = new ArrayList<>(lines);
      changed.set(line, "{\"indexes\":[" + definitions + "]}");
      final int expected = line + 1;
      final var refusal = assertThrows(ExportRefusedException.class,
          () -> load(sealed(changed), directory.resolve("copy")), definitions);
      assertTrue(refusal.firstLine() <= expected && expected <= refusal.lastLine(), message(refusal));
      assertFalse(Files.exists(directory.resolve("copy")));
    }
  }

  @Test
  void theCopyServesAQueryOfEveryIndexAfterMoreCommits() throws IOException {
    final Path source = write(directory.resolve("source"), records(),
        both(insert(RECORDS), create(everyKind().toArray(IndexDef[]::new))), MORE);
    final Path copy = directory.resolve("copy");
    load(export(source), copy);
    for (final Path path : List.of(source, copy)) {
      try (var database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          var writer = session.beginNodeTrx()) {
        CHANGE.apply(writer, session);
        writer.commit();
        MORE.apply(writer, session);
        writer.commit();
        writer.revertTo(3);
        writer.commit();
      }
    }
    try (var from = Databases.openJsonDatabase(source);
        var to = Databases.openJsonDatabase(copy);
        var expected = from.beginResourceSession(RESOURCE);
        var actual = to.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= expected.getMostRecentRevisionNumber(); revision++) {
        SameAnswers.assertSameIndexes(expected, actual, revision);
      }
    }
  }
}
