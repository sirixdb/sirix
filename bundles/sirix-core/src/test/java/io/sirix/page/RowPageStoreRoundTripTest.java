/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.ShapeFixture;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-260 for the pages that a writer really makes: every fragment of every revision of a JSON store
 * with texts, times of day, deep nesting, large values, updates and deletes.
 */
@Verifies("FMT-260")
final class RowPageStoreRoundTripTest {

  private static final String RESOURCE = "resource";
  private static final int RECORDS = 400;
  private static final int COMMITS = 14;

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The test takes the slotted form of each page and makes the row form itself. */
  @BeforeEach
  void keepThePagesSlotted() {
    forms = ForcedForms.slotted();
  }

  @AfterEach
  void letTheWriterChoose() {
    forms.close();
  }

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyStoredPageComesBack(final VersioningType versioning) throws IOException {
    writeStore(versioning, new Random(7));
    final RowPageRoundTrip roundTrip = new RowPageRoundTrip();
    final ResourceConfiguration config = ResourceConfiguration.deserialize(resource());
    final TreeSet<String> sections = new TreeSet<>();
    final List<Integer> overflows = new ArrayList<>();
    StoredDocumentPages.visit(resource(), (page, bytes) -> {
      final byte[] image = roundTrip.require(config, page, bytes);
      final RowPageImage read = RowPageCheck.check(image, roundTrip.shapes());
      overflows.add(read.references().size());
      sections.addAll(RowPageModel.read(Arrays.copyOf(read.body(), read.bodyBytes()), read.pageKey(),
          ShapeFixture.shapes(roundTrip.shapes())).sections);
    });
    assertTrue(roundTrip.pages > COMMITS && roundTrip.records > 5_000, roundTrip::toString);
    assertTrue(overflows.stream().mapToInt(Integer::intValue).sum() > 10, "no large values");
    assertTrue(sections.containsAll(List.of("class 1", "class 4", "class 7", "class 12", "dictionary", "own texts",
        "relative links")), sections::toString);
    // Half the pages at least are worth it, and none that is chosen is larger than before.
    assertTrue(roundTrip.rowPages * 2 > roundTrip.pages, roundTrip::toString);
    assertTrue(roundTrip.chosenBytes + roundTrip.shapeBytes() < roundTrip.slottedBytes, roundTrip::toString);
    assertEquals(roundTrip.pages, roundTrip.rowPages + roundTrip.declined.values().stream().mapToInt(n -> n).sum());
  }

  private Path resource() {
    return directory.resolve("db").resolve("resources").resolve(RESOURCE);
  }

  private void writeStore(final VersioningType versioning, final Random random) {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      final StringBuilder json = new StringBuilder("[");
      for (int i = 0; i < RECORDS; i++) {
        json.append(i == 0
            ? ""
            : ",").append(record(random, i));
      }
      json.append(",").append("[".repeat(60)).append("\"deep\"").append("]".repeat(60)).append("]");
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()));
        for (int commit = 0; commit < COMMITS; commit++) {
          change(writer, random);
          writer.commit();
        }
      }
    }
  }

  private static String record(final Random random, final int i) {
    return "{\"id\":" + i + ",\"at\":\"" + time(random, i) + "\",\"seen\":\"2024-03-" + (10 + i % 20)
        + "T0" + i % 10 + ":15:30Z\",\"day\":\"2024-0" + (1 + i % 9) + "-01\",\"kind\":\"" + (i % 3 == 0
            ? "commit"
            : "comment")
        + "\",\"text\":\"text " + random.nextInt() + " é\",\"tags\":[\"a\",\"b\"," + i % 7 + ",true,null],\"geo\":{\"x\":"
        + random.nextInt(9_000) / 8.0 + ",\"y\":{\"z\":[{\"deep\":" + random.nextLong() + "},[],{}]}}"
        + (i % 50 == 0
            ? ",\"large\":\"" + "x".repeat(1_500 + i) + "\""
            : "")
        + "}";
  }

  private static String time(final Random random, final int i) {
    return "2024-02-29T" + (10 + i % 14) + ":" + (10 + random.nextInt(50)) + ":" + (10 + random.nextInt(50)) + "."
        + (100 + random.nextInt(900)) + "Z";
  }

  /** Change values, take out subtrees and put in new ones, at random places. */
  private static void change(final JsonNodeTrx writer, final Random random) {
    writer.moveToDocumentRoot();
    final List<Long> keys = new ArrayList<>();
    final Axis axis = new DescendantAxis(writer);
    while (axis.hasNext()) {
      keys.add(axis.nextLong());
    }
    for (int i = 0; i < 25; i++) {
      if (!writer.moveTo(keys.get(random.nextInt(keys.size())))) {
        continue;
      }
      if (writer.isStringValue()) {
        writer.setStringValue(switch (random.nextInt(4)) {
          case 0 -> "2023-02-29T10:00:00Z";
          case 1 -> time(random, i);
          case 2 -> "y".repeat(random.nextInt(3_000));
          default -> "changed " + i;
        });
      } else if (writer.isNumberValue()) {
        writer.setNumberValue(switch (random.nextInt(6)) {
          case 0 -> new BigDecimal("1.50");
          case 1 -> BigInteger.TWO.pow(90 + random.nextInt(9_000));
          case 2 -> -0.0;
          case 3 -> 1.5f;
          case 4 -> random.nextLong();
          default -> random.nextInt();
        });
      } else if (writer.isObject() && random.nextInt(3) == 0) {
        writer.remove();
      } else if (writer.isObject()) {
        writer.insertObjectRecordAsFirstChild("new" + random.nextInt(5), random.nextBoolean()
            ? new StringValue(time(random, i))
            : new NumberValue(random.nextInt(9)));
      } else if (writer.isArray()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(record(random, i)), JsonNodeTrx.Commit.NO);
      }
    }
  }
}
