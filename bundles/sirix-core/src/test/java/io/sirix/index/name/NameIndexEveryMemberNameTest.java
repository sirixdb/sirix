/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A NAME index holds every member name JSON allows, the empty one and those with U+0000 among them,
 * and keeps them apart (FMT-305).
 */
final class NameIndexEveryMemberNameTest {

  /** Names that differ only in what stands at their end, where the index key has its chunk number. */
  private static final List<String> NAMES = List.of("", "\0", "\0\0", "\0\0\0\0\0", "a", "a\0", "a\0\0", "\0a", "a\0a",
      "\1", "a\1", "é", "é\0", "\uFFFD", "\uFFFD\0", "?", " ");

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    return Stream.of(VersioningType.values())
                 .flatMap(type -> Stream.of(Arguments.of(type, true), Arguments.of(type, false)));
  }

  @ParameterizedTest(name = "{0}, index before the data: {1}")
  @MethodSource("stores")
  @Verifies("FMT-305")
  void everyNameFindsItsOwnMembers(final VersioningType versioning, final boolean indexFirst) {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Set<IndexDef> definitions = Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON));
    final List<Map<String, Set<Long>>> revisions = new ArrayList<>();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        final long array = writer.getNodeKey();
        if (indexFirst) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions, writer);
        }
        final Map<String, Set<Long>> members = new HashMap<>();
        for (int object = 0; object < 3; object++) {
          insertObject(writer, array, members);
        }
        if (!indexFirst) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions, writer);
        }
        writer.commit();
        revisions.add(copy(members));

        for (int name = 0; name < NAMES.size(); name += 2) {
          final long key = members.get(NAMES.get(name)).iterator().next();
          members.get(NAMES.get(name)).remove(key);
          assertTrue(writer.moveTo(key));
          writer.remove();
        }
        insertObject(writer, array, members);
        writer.commit();
        revisions.add(copy(members));
        check(session, revisions);
      }
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession("data")) {
      check(session, revisions);
    }
  }

  private static void insertObject(final JsonNodeTrx writer, final long array, final Map<String, Set<Long>> members) {
    writer.moveTo(array);
    writer.insertObjectAsFirstChild();
    final long object = writer.getNodeKey();
    for (final String name : NAMES) {
      writer.moveTo(object);
      writer.insertObjectRecordAsLastChild(name, new StringValue(name));
      members.computeIfAbsent(name, _ -> new HashSet<>()).add(writer.getNodeKey());
    }
  }

  private static Map<String, Set<Long>> copy(final Map<String, Set<Long>> members) {
    final Map<String, Set<Long>> copy = new HashMap<>();
    members.forEach((name, keys) -> copy.put(name, Set.copyOf(keys)));
    return copy;
  }

  private static void check(final JsonResourceSession session, final List<Map<String, Set<Long>>> revisions) {
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        final var controller = session.getRtxIndexController(revision);
        final IndexDef names =
            controller.getIndexes().getIndexDefs().stream().filter(IndexDef::isNameIndex).findFirst().orElseThrow();
        final Map<String, Set<Long>> expected = revisions.get(revision - 1);
        final Set<Long> all = new HashSet<>();
        for (final String name : NAMES) {
          assertEquals(expected.get(name),
              nodes(controller.openNameIndex(reader.getStorageEngineReader(), names,
                  controller.createNameFilter(Set.of(name)))),
              () -> "members named " + name.codePoints().boxed().toList());
          all.addAll(expected.get(name));
        }
        assertEquals(all, nodes(
            controller.openNameIndex(reader.getStorageEngineReader(), names, new NameFilter(Set.<QNm>of(), Set.of()))),
            "all members");
      }
    }
  }

  private static Set<Long> nodes(final Iterator<NodeReferences> hits) {
    final Set<Long> nodes = new HashSet<>();
    while (hits.hasNext()) {
      hits.next().getNodeKeys().forEach(nodes::add);
    }
    return nodes;
  }
}
