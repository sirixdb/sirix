/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.gson.JsonObject;
import io.brackit.query.jdm.Item;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeTrx.CheckParentNode;
import io.sirix.api.json.JsonNodeTrx.Commit;
import io.sirix.api.json.JsonNodeTrx.SkipRootToken;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The members of a fragment whose own brackets are left out stand where the call names, in their
 * order (TXN-923).
 */
@Verifies("TXN-923")
final class SiblingFragmentTest {

  @TempDir
  Path directory;

  private enum Source {
    GSON, JACKSON, ITEM
  }

  /** A value with its text, as the query layer hands it over and as a parser reads it. */
  private record Value(Sequence item, String text) {
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  void everyFragmentStandsBesideItsNeighbour(final HashType hashType) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").hashType(hashType).build());
      try (var session = database.beginResourceSession("resource"); var writer = session.beginNodeTrx()) {
        final SplittableRandom random = new SplittableRandom(923);
        for (int round = 0; round < 300; round++) {
          final boolean isObject = random.nextBoolean();
          final Value fragment = container(random, isObject, 1 + random.nextInt(4), 2);
          for (final Source source : Source.values()) {
            for (int at = 0; at < 3; at++) {
              check(writer, hashType, isObject, fragment, source, at, random.nextBoolean());
            }
          }
        }
      }
    }
  }

  /** The difference of the revision names each member once, in the order of the document. */
  @ParameterizedTest
  @EnumSource(Source.class)
  void theDifferenceNamesEveryMember(final Source source) {
    final Value fragment = container(new SplittableRandom(3), true, 4, 1);
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(true).build());
      try (var session = database.beginResourceSession("resource"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"x\":1,\"y\":2}"));
        for (final boolean isLeft : new boolean[] {true, false}) {
          final Set<Long> expected = new HashSet<>();
          final long newest = writer.getMaxNodeKey();
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          final long parent = writer.getNodeKey();
          writer.moveToFirstChild();
          insert(writer, fragment, source, isLeft);
          writer.commit();
          writer.moveTo(parent);
          for (boolean hasNext = writer.moveToFirstChild(); hasNext; hasNext = writer.moveToRightSibling()) {
            if (writer.getNodeKey() > newest) {
              expected.add(writer.getNodeKey());
            }
          }
          assertEquals(4, expected.size());
          final List<Long> named = new ArrayList<>();
          try (var reader = session.beginNodeReadOnlyTrx()) {
            for (final JsonObject operation : reader.getUpdateOperations()) {
              named.add(operation.getAsJsonObject("insert").get("nodeKey").getAsLong());
            }
          }
          assertEquals(4, named.size(), named.toString());
          assertEquals(expected, new HashSet<>(named));
        }
      }
    }
  }

  private static void check(final JsonNodeTrx writer, final HashType hashType, final boolean isObject,
      final Value fragment, final Source source, final int at, final boolean isLeft) {
    final List<String> members = new ArrayList<>(isObject
        ? List.of("\"x\":1", "\"y\":{\"z\":[2]}", "\"w\":[]")
        : List.of("1", "{\"z\":[2]}", "[]"));
    final String open = isObject
        ? "{"
        : "[";
    final String close = isObject
        ? "}"
        : "]";
    writer.moveToDocumentRoot();
    writer.insertSubtreeAsFirstChild(
        JsonShredder.createStringReader("[0," + open + String.join(",", members) + close + ",3]"), Commit.NO);
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.moveToRightSibling();
    writer.moveToFirstChild();
    for (int i = 0; i < at; i++) {
      writer.moveToRightSibling();
    }
    insert(writer, fragment, source, isLeft);
    final String inner = fragment.text.substring(1, fragment.text.length() - 1);
    members.add(isLeft
        ? at
        : at + 1, inner);
    final String message = source + " at " + at + (isLeft
        ? " left "
        : " right ") + fragment.text;
    assertEquals("[0," + open + String.join(",", members) + close + ",3]",
        JsonImportRoutesPropertyTest.print(writer).replace("E0", ""), message);
    JsonStructuralHashInvariantTest.assertGraph(writer, hashType);
    writer.rollback();
  }

  private static void insert(final JsonNodeTrx writer, final Value fragment, final Source source,
      final boolean isLeft) {
    switch (source) {
      case GSON -> {
        final var reader = JsonShredder.createStringReader(fragment.text);
        if (isLeft) {
          writer.insertSubtreeAsLeftSibling(reader, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        } else {
          writer.insertSubtreeAsRightSibling(reader, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        }
      }
      case JACKSON -> {
        final var parser = JacksonJsonShredder.createStringParser(fragment.text);
        if (isLeft) {
          writer.insertSubtreeAsLeftSibling(parser, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        } else {
          writer.insertSubtreeAsRightSibling(parser, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        }
      }
      case ITEM -> {
        final Item item = (Item) fragment.item;
        if (isLeft) {
          writer.insertSubtreeAsLeftSibling(item, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        } else {
          writer.insertSubtreeAsRightSibling(item, Commit.NO, CheckParentNode.NO, SkipRootToken.YES);
        }
      }
    }
  }

  private static Value container(final SplittableRandom random, final boolean isObject, final int size,
      final int depth) {
    final QNm[] names = new QNm[size];
    final Sequence[] values = new Sequence[size];
    final List<String> texts = new ArrayList<>();
    for (int i = 0; i < size; i++) {
      final int kind = depth == 0
          ? random.nextInt(2)
          : random.nextInt(4);
      final Value value = switch (kind) {
        case 0 -> {
          final int number = random.nextInt(10);
          yield new Value(new Int32(number), Integer.toString(number));
        }
        case 1 -> new Value(new Null(), "null");
        default -> container(random, kind == 2, random.nextInt(3), depth - 1);
      };
      names[i] = new QNm("m" + depth + i);
      values[i] = value.item;
      texts.add(isObject
          ? "\"m" + depth + i + "\":" + value.text
          : value.text);
    }
    return isObject
        ? new Value(new ArrayObject(names, values), "{" + String.join(",", texts) + "}")
        : new Value(new DArray(List.of(values)), "[" + String.join(",", texts) + "]");
  }
}
