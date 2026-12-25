package io.sirix.access.trx.node.json;

import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.service.json.replay.JsonIdentityDeltaReader;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The elements of an array have no name and no class of their own, so a renamed or moved array
 * changes where they stand without changing them. An index that keys values by class has to follow.
 */
final class JsonIdentityReclassifiedValueTest {

  @TempDir
  Path directory;

  @Test
  void elementsOfARenamedArrayAreFoundUnderItsNewPathOnly() {
    final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON);
    final Path source = directory.resolve("source");
    final Path target = directory.resolve("target");
    for (final Path path : List.of(source, target)) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (var database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("resource").build());
      }
    }
    try (var from = Databases.openJsonDatabase(source);
        var to = Databases.openJsonDatabase(target);
        var original = from.beginResourceSession("resource");
        var copy = to.beginResourceSession("resource");
        var writer = original.beginNodeTrx();
        var importer = copy.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("[{\"a\":[\"x\",\"y\",[\"z\"]]},{\"a\":[[]],\"b\":[[]]}]"),
          JsonNodeTrx.Commit.NO);
      original.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(values), writer);
      writer.commit();
      // Both names have a class already, so the array goes from one to the other.
      writer.moveTo(3);
      writer.setObjectKeyName("b");
      writer.commit();
      copy.getWtxIndexController(importer.getRevisionNumber()).createIndexes(Set.of(values), importer);

      try (var first = original.beginNodeReadOnlyTrx(1); var second = original.beginNodeReadOnlyTrx(2)) {
        ((InternalJsonNodeTrx) importer).importRevision(JsonIdentityDeltaReader.snapshot(first, 1), first);
        ((InternalJsonNodeTrx) importer).importRevision(JsonIdentityDeltaReader.between(first, second, 2), second);
      }

      for (final var session : List.of(original, copy)) {
        try (var rtx = session.beginNodeReadOnlyTrx(2)) {
          assertEquals(List.of(4L), found(rtx, "/[]/b/[]", "x"));
          assertEquals(List.of(), found(rtx, "/[]/a/[]", "x"));
          assertEquals(List.of(5L), found(rtx, "/[]/b/[]", "y"));
          assertEquals(List.of(7L), found(rtx, "/[]/b/[]/[]", "z"));
          assertEquals(List.of(), found(rtx, "/[]/a/[]/[]", "z"));
        }
      }
    }
  }

  private static List<Long> found(final JsonNodeReadOnlyTrx rtx, final String path, final String value) {
    final var controller = rtx.getResourceSession().getRtxIndexController(rtx.getRevisionNumber());
    final var entries =
        controller.openCASIndex(rtx.getStorageEngineReader(), controller.getIndexes().getIndexDef(0, IndexType.CAS),
            controller.createCASFilter(Set.of(path), new Str(value), SearchMode.EQUAL, new JsonPCRCollector(rtx)));
    final List<Long> keys = new ArrayList<>();
    while (entries.hasNext()) {
      final var nodes = entries.next().getNodeKeys().getLongIterator();
      while (nodes.hasNext()) {
        keys.add(nodes.next());
      }
    }
    return keys;
  }
}
