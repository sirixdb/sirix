/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page of random commits has fragments of both forms, of which each may change, remove and add records of the ones before it. What
 * a filter counts there is what it counts in a plain list of the records of that revision, the first time and when it comes back.
 */
@Verifies("FMT-279")
final class RowFragmentsHistoryPropertyTest {

  private static final int RECORDS = 900;
  private static final int NUMBERS = 60;
  private static final String[] OPERATORS = {"eq", "ne", "lt", "le", "gt", "ge"};

  private record Item(@Nullable Integer number, String text) {
    Item with(final int other) {
      return new Item(other, text);
    }

    Item with(final String other) {
      return new Item(number, other);
    }

    String json() {
      return "{" + (number == null
          ? ""
          : "\"number\":" + number + ",") + "\"text\":\"" + text + "\",\"other\":[{\"number\":7},{\"number\":8}]}";
    }
  }

  private static Item item(final Random random) {
    return new Item(random.nextInt(8) == 0
        ? null
        : random.nextInt(NUMBERS), "text " + random.nextInt(9));
  }

  @Property(tries = 60)
  void aFilterOverFragmentsCountsWhatTheRecordsSay(@ForAll final long seed) throws IOException {
    final Random random = new Random(seed);
    final VersioningType versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    final Path location = Files.createTempDirectory("fragments");
    try {
      final List<List<Item>> revisions = write(location, versioning, random);
      for (int i = 0; i < 6; i++) {
        final int revision = i < 2
            ? revisions.size()
            : 1 + random.nextInt(revisions.size());
        check(location, revision, revisions.get(revision - 1), random);
      }
    } finally {
      RowScanStores.clearCaches();
      Databases.removeDatabase(location.resolve("db"));
      Files.deleteIfExists(location);
    }
  }

  private static List<List<Item>> write(final Path location, final VersioningType versioning, final Random random) {
    final int commits = 1 + random.nextInt(6);
    final int formsSeed = random.nextInt();
    final int rowsInTen = random.nextInt(11);
    final Path database = location.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    final List<List<Item>> revisions = new ArrayList<>();
    final List<Item> items = new ArrayList<>();
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      items.add(item(random));
      document.append(i == 0
          ? ""
          : ",").append(items.get(i).json());
    }
    try (
        final ForcedForms _ = ForcedForms.on(
            (page, revision) -> new Random(formsSeed + page * 31 + revision * 1_009L).nextInt(1 << 20) % 10 < rowsInTen);
        final Database<JsonResourceSession> open = Databases.openJsonDatabase(database)) {
      open.createResource(ResourceConfiguration.newBuilder("r")
                                               .versioningApproach(versioning)
                                               .maxNumberOfRevisionsToRestore(2 + random.nextInt(5))
                                               .buildPathSummary(true)
                                               .build());
      try (final JsonResourceSession session = open.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        // This commits the first revision.
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
        revisions.add(List.copyOf(items));
        for (int commit = 0; commit < commits; commit++) {
          change(writer, items, random);
          writer.commit();
          revisions.add(List.copyOf(items));
        }
        assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
      }
    }
    return revisions;
  }

  private static void change(final JsonNodeTrx writer, final List<Item> items, final Random random) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    assertTrue(writer.moveToFirstChild());
    final int oneOf = 1 << random.nextInt(8);
    for (int i = 0; i < items.size(); i++) {
      final long key = writer.getNodeKey();
      final Item item = items.get(i);
      if (random.nextInt(oneOf) == 0) {
        switch (random.nextInt(4)) {
          case 0 -> {
            if (item.number != null) {
              final Item changed = item.with(random.nextInt(NUMBERS));
              writer.moveToFirstChild();
              assertEquals(NodeKind.OBJECT_NAMED_NUMBER, writer.getKind());
              writer.setNumberValue(changed.number);
              items.set(i, changed);
            }
          }
          case 1 -> {
            final Item changed = item.with("text " + random.nextInt(9));
            writer.moveToFirstChild();
            if (item.number != null) {
              writer.moveToRightSibling();
            }
            assertEquals(NodeKind.OBJECT_NAMED_STRING, writer.getKind());
            writer.setStringValue(changed.text);
            items.set(i, changed);
          }
          case 2 -> {
            final Item added = item(random);
            writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader(added.json()),
                JsonNodeTrx.Commit.NO);
            items.add(i + 1, added);
          }
          default -> {
            if (i + 1 < items.size()) {
              writer.moveToRightSibling();
              writer.remove();
              items.remove(i + 1);
            }
          }
        }
        writer.moveTo(key);
      }
      if (i + 1 < items.size()) {
        assertTrue(writer.moveToRightSibling());
      }
    }
  }

  private static void check(final Path location, final int revision, final List<Item> items, final Random random) {
    final int operator = random.nextInt(OPERATORS.length);
    final int number = random.nextInt(NUMBERS + 2) - 1;
    final String text = "text " + random.nextInt(10);
    final boolean ofNumber = random.nextInt(3) != 0;
    final String query = "count(for $u in jn:doc('db','r'," + revision + ")[] where $u." + (ofNumber
        ? "number " + OPERATORS[operator] + " " + number
        : "text " + OPERATORS[operator & 1] + " \"" + text + '"') + " return $u)";
    final long expected = items.stream().filter(item -> ofNumber
        ? item.number != null && compares(operator, Integer.compare(item.number, number))
        : compares(operator & 1, item.text.compareTo(text))).count();
    RowScanStores.clearCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(location).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      for (int run = 1; run <= 3; run++) {
        final StringWriter answer = new StringWriter();
        // The executor of a chain keeps results, so each run has one of its own.
        try (var chain = SirixCompileChain.createWithJsonStore(store); PrintWriter out = new PrintWriter(answer)) {
          new StringSerializer(out).serialize(new Query(chain, query).execute(context));
        }
        assertEquals(Long.toString(expected), answer.toString(), "run " + run + " of " + query);
      }
    }
  }

  private static boolean compares(final int operator, final int order) {
    return switch (operator) {
      case 0 -> order == 0;
      case 1 -> order != 0;
      case 2 -> order < 0;
      case 3 -> order <= 0;
      case 4 -> order > 0;
      default -> order >= 0;
    };
  }
}
