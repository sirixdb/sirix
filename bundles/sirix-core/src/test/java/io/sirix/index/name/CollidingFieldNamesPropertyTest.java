/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.jspecify.annotations.Nullable;

/**
 * FMT-504 for random histories of JSON documents whose field names have the same or neighbouring
 * hash values, beside a plain tree.
 */
final class CollidingFieldNamesPropertyTest {

  private static final List<String> CHAIN = List.of("Aa", "BB", "C#", "Ab", "BC", "Ac");
  private static final List<String> EDGES = List.of("f5a5a608", "bmgkAEr", "", "bmgkAEt", "bmgkAEq", "aAgaAXp");

  private static final IndexDef PATHS = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON);
  private static final IndexDef VALUES = IndexDefs.createCASIdxDef(false, Type.INR, Set.of(), 1, IndexDef.DbType.JSON);
  private static final IndexDef NAMES = IndexDefs.createNameIdxDef(2, IndexDef.DbType.JSON);

  enum Edit {
    OBJECT, NUMBER, RENAME, REMOVE, COMMIT, REVERT, REOPEN
  }

  private record Step(Edit edit, int node, int name) {
  }

  /** A field, or the document's object, whose key is not asked for. */
  private static final class Node {
    private final long key;
    private final @Nullable Integer number;
    private final Map<String, Node> fields = new LinkedHashMap<>();

    Node(final long key, final @Nullable Integer number) {
      this.key = key;
      this.number = number;
    }

    Node copy() {
      final Node copy = new Node(key, number);
      fields.forEach((name, field) -> copy.fields.put(name, field.copy()));
      return copy;
    }
  }

  private record Field(Node owner, String name, Node node) {
  }

  private static final class History {
    private final java.nio.file.Path location;
    private final List<String> names;
    private final List<@Nullable Node> revisions = new ArrayList<>();
    private Database<JsonResourceSession> database;
    private JsonResourceSession session;
    private JsonNodeTrx writer;
    private Node root;

    History(final java.nio.file.Path location, final List<String> names) {
      this.location = location;
      this.names = names;
    }

    void replay(final VersioningType versioning, final List<Step> steps) {
      Databases.createJsonDatabase(new DatabaseConfiguration(location));
      try {
        database = Databases.openJsonDatabase(location);
        database.createResource(ResourceConfiguration.newBuilder("data")
                                                     .buildPathSummary(true)
                                                     .versioningApproach(versioning)
                                                     .maxNumberOfRevisionsToRestore(3)
                                                     .build());
        session = database.beginResourceSession("data");
        writer = session.beginNodeTrx();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(PATHS, VALUES, NAMES), writer);
        revisions.add(null);
        writer.insertObjectAsFirstChild();
        root = new Node(writer.getNodeKey(), null);
        steps.forEach(this::apply);
        commit();
        close();
        Databases.clearGlobalCaches();
        open();
        for (int revision = 1; revision < revisions.size(); revision++) {
          check(revision);
        }
      } finally {
        close();
      }
    }

    private void open() {
      database = Databases.openJsonDatabase(location);
      session = database.beginResourceSession("data");
    }

    private void close() {
      if (writer != null) {
        writer.rollback();
        writer.close();
        writer = null;
      }
      if (session != null) {
        session.close();
        session = null;
      }
      if (database != null) {
        database.close();
        database = null;
      }
    }

    private void commit() {
      writer.commit();
      revisions.add(root.copy());
    }

    private static void collect(final Node owner, final List<Node> objects, final List<Field> fields) {
      objects.add(owner);
      owner.fields.forEach((name, node) -> {
        fields.add(new Field(owner, name, node));
        if (node.number == null) {
          collect(node, objects, fields);
        }
      });
    }

    private void apply(final Step step) {
      final List<Node> objects = new ArrayList<>();
      final List<Field> fields = new ArrayList<>();
      collect(root, objects, fields);
      final String name = names.get(step.name() % names.size());
      switch (step.edit()) {
        case OBJECT, NUMBER -> {
          final Node owner = objects.get(step.node() % objects.size());
          if (!owner.fields.containsKey(name)) {
            writer.moveTo(owner.key);
            final Integer number = step.edit() == Edit.NUMBER
                ? step.node() % 3
                : null;
            writer.insertObjectRecordAsFirstChild(name, number == null
                ? new ObjectValue()
                : new NumberValue(number));
            owner.fields.put(name, new Node(fieldKey(owner, name), number));
          }
        }
        case RENAME -> {
          if (!fields.isEmpty()) {
            final Field field = fields.get(step.node() % fields.size());
            if (!field.owner().fields.containsKey(name)) {
              writer.moveTo(field.node().key);
              writer.setObjectKeyName(name);
              field.owner().fields.remove(field.name());
              field.owner().fields.put(name, field.node());
            }
          }
        }
        case REMOVE -> {
          if (!fields.isEmpty()) {
            final Field field = fields.get(step.node() % fields.size());
            writer.moveTo(field.node().key);
            writer.remove();
            field.owner().fields.remove(field.name());
          }
        }
        case COMMIT -> {
          commit();
          check(revisions.size() - 1);
        }
        case REVERT -> {
          commit();
          final int target = 1 + step.node() % (revisions.size() - 1);
          writer.revertTo(target);
          root = revisions.get(target).copy();
          commit();
          check(revisions.size() - 1);
        }
        case REOPEN -> {
          commit();
          close();
          Databases.clearGlobalCaches();
          open();
          check(1 + step.node() % (revisions.size() - 1));
          writer = session.beginNodeTrx();
        }
      }
    }

    /** The new field is the first child of its object. */
    private long fieldKey(final Node owner, final String name) {
      writer.moveTo(owner.key);
      assertTrue(writer.moveToFirstChild());
      assertEquals(name, writer.getName().getLocalName());
      return writer.getNodeKey();
    }

    private record PathClass(List<String> steps, List<Node> nodes) {
      Path<QNm> path() {
        final Path<QNm> path = new Path<>();
        steps.forEach(step -> path.childObjectField(new QNm(step)));
        return path;
      }

      Set<Long> keys() {
        final Set<Long> keys = new TreeSet<>();
        nodes.forEach(node -> keys.add(node.key));
        return keys;
      }
    }

    private static void classify(final Node owner, final List<String> above, final Map<String, PathClass> classes) {
      owner.fields.forEach((name, node) -> {
        final List<String> steps = new ArrayList<>(above);
        steps.add(name);
        classes.computeIfAbsent(steps.toString(), _ -> new PathClass(steps, new ArrayList<>())).nodes().add(node);
        classify(node, steps, classes);
      });
    }

    private void check(final int revision) {
      final String when = "revision " + revision + ": ";
      final Map<String, PathClass> classes = new TreeMap<>();
      classify(revisions.get(revision), List.of(), classes);
      final Map<String, Set<Long>> named = new TreeMap<>();
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
          final PathSummaryReader summary = session.openPathSummary(revision)) {
        final Map<String, Long> references = new TreeMap<>();
        for (final PathClass path : classes.values()) {
          references.put(path.steps().toString(), (long) path.nodes().size());
          named.computeIfAbsent(path.steps().getLast(), _ -> new TreeSet<>()).addAll(path.keys());
          for (final Node node : path.nodes()) {
            assertTrue(reader.moveTo(node.key));
            assertEquals(path.steps().getLast(), reader.getName().getLocalName(), when + "name of " + node.key);
          }
        }
        assertEquals(references, references(summary), when + "path classes");
        checkIndexes(reader, classes.values(), named, when);
      }
    }

    private static Map<String, Long> references(final PathSummaryReader summary) {
      final Map<String, Long> references = new TreeMap<>();
      summary.moveToDocumentRoot();
      references(summary, List.of(), references);
      return references;
    }

    private static void references(final PathSummaryReader summary, final List<String> above,
        final Map<String, Long> references) {
      if (summary.moveToFirstChild()) {
        do {
          final List<String> steps = new ArrayList<>(above);
          steps.add(summary.getName().getLocalName());
          references.merge(steps.toString(), summary.getReferences(), Long::sum);
          final long key = summary.getNodeKey();
          references(summary, steps, references);
          summary.moveTo(key);
        } while (summary.moveToRightSibling());
      }
    }

    private void checkIndexes(final JsonNodeReadOnlyTrx reader, final Iterable<PathClass> classes,
        final Map<String, Set<Long>> named, final String when) {
      final var controller = session.getRtxIndexController(reader.getRevisionNumber());
      final var pages = reader.getStorageEngineReader();
      final JsonPCRCollector collector = new JsonPCRCollector(reader);
      for (final PathClass path : classes) {
        final Set<Path<QNm>> asked = Set.of(path.path());
        assertEquals(path.keys(),
            nodes(controller.openPathIndex(pages, definition(reader, PATHS), new PathFilter(asked, collector))),
            when + "PATH index at " + path.steps());
        for (int number = 0; number < 3; number++) {
          final Set<Long> expected = new TreeSet<>();
          for (final Node node : path.nodes()) {
            if (node.number != null && node.number == number) {
              expected.add(node.key);
            }
          }
          assertEquals(expected,
              nodes(controller.openCASIndex(pages, definition(reader, VALUES),
                  new CASFilter(asked, new Int32(number), SearchMode.EQUAL, collector))),
              when + "CAS index for " + number + " at " + path.steps());
        }
      }
      named.forEach((name, keys) -> assertEquals(keys, nodes(
          controller.openNameIndex(pages, definition(reader, NAMES), new NameFilter(Set.of(new QNm(name)), Set.of()))),
          when + "NAME index for " + name));
    }

    private IndexDef definition(final JsonNodeReadOnlyTrx reader, final IndexDef created) {
      return session.getRtxIndexController(reader.getRevisionNumber())
                    .getIndexes()
                    .getIndexDefs()
                    .stream()
                    .filter(definition -> definition.getType() == created.getType())
                    .findFirst()
                    .orElseThrow();
    }

    private static Set<Long> nodes(final Iterator<NodeReferences> answer) {
      final Set<Long> found = new TreeSet<>();
      answer.forEachRemaining(references -> references.getNodeKeys().forEach(found::add));
      return found;
    }
  }

  @Provide
  Arbitrary<List<String>> names() {
    return Arbitraries.of(CHAIN, EDGES).flatMap(Arbitraries::shuffle).map(names -> names.subList(0, 4));
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return steps(Arbitraries.of(Edit.class));
  }

  /** Renames and the fields that take the names they leave. */
  @Provide
  Arbitrary<List<Step>> renames() {
    return steps(Arbitraries.of(Edit.OBJECT, Edit.NUMBER, Edit.RENAME, Edit.RENAME, Edit.COMMIT, Edit.REOPEN));
  }

  private static Arbitrary<List<Step>> steps(final Arbitrary<Edit> edits) {
    return Combinators.combine(edits, Arbitraries.integers().between(0, 0xffff),
        Arbitraries.integers().between(0, 0xffff)).as(Step::new).list().ofMinSize(1).ofMaxSize(25);
  }

  @Property(tries = 200)
  @Verifies("FMT-504")
  void everyRevisionAnswersWithTheFieldsOfItsDocument(@ForAll("names") final List<String> names,
      @ForAll("steps") final List<Step> steps, @ForAll final VersioningType versioning) {
    replay(names, steps, versioning);
  }

  @Property(tries = 200)
  @Verifies("FMT-504")
  void aRenamedFieldLeavesItsClass(@ForAll("names") final List<String> names, @ForAll("renames") final List<Step> steps,
      @ForAll final VersioningType versioning) {
    replay(names, steps, versioning);
  }

  private static void replay(final List<String> names, final List<Step> steps, final VersioningType versioning) {
    final java.nio.file.Path directory = temporaryDirectory();
    try {
      new History(directory, names).replay(versioning, steps);
    } finally {
      Databases.removeDatabase(directory);
    }
  }

  private static java.nio.file.Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("colliding-fields").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
