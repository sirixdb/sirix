/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ByteStringValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * TXN-921: a member's value is stored as given at each place it can be inserted and in each form a
 * caller can hand it in, and the statistics of its path count it.
 */
@Verifies("TXN-921")
class MemberValueFormsTest {

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(
        ResourceConfiguration.newBuilder("data").buildPathSummary(true).buildPathStatistics(true).build());
    session = database.beginResourceSession("data");
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private String print() {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out).build().call();
    return out.toString();
  }

  private void checkStatistics(final String smallest, final String largest, final long count) {
    try (final PathSummaryReader summary = session.openPathSummary()) {
      final PathNode path = summary.findPathsByLocalName("a").getFirst();
      assertEquals(count, path.getStatsValueCount());
      assertArrayEquals(smallest.getBytes(StandardCharsets.UTF_8), path.getStatsMinBytes());
      assertArrayEquals(largest.getBytes(StandardCharsets.UTF_8), path.getStatsMaxBytes());
    }
  }

  /** A caller's own kind of value, which may hold the text as bytes. */
  private record OwnText(byte[] getValue) implements ObjectRecordValue<byte[]> {
    @Override
    public NodeKind getKind() {
      return NodeKind.STRING_VALUE;
    }
  }

  @Test
  void eachFormOfATextIsStoredAndCounted() {
    final byte[] buffer = "xx\u00E9yy".getBytes(StandardCharsets.UTF_8);
    final ByteStringValue slice = new ByteStringValue();
    slice.set(buffer, 2, 2);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      final long array = writer.getNodeKey();
      for (final ObjectRecordValue<?> value : new ObjectRecordValue<?>[] {new StringValue("b\u00E9"), slice,
          new ByteStringValue("d".getBytes(StandardCharsets.UTF_8)),
          new OwnText("c\u00E9".getBytes(StandardCharsets.UTF_8))}) {
        writer.moveTo(array);
        writer.insertObjectAsLastChild();
        writer.insertObjectRecordAsFirstChild("a", value);
      }
      writer.commit();
    }
    assertEquals("[{\"a\":\"b\u00E9\"},{\"a\":\"\u00E9\"},{\"a\":\"d\"},{\"a\":\"c\u00E9\"}]", print());
    checkStatistics("b\u00E9", "\u00E9", 4);
  }

  @Test
  void eachPlaceStoresAndCountsTheText() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      final long array = writer.getNodeKey();
      writer.insertObjectAsFirstChild();
      assertSame(writer, writer.insertObjectRecordAsFirstChild("a", new StringValue("first")));
      writer.moveTo(array);
      writer.insertObjectAsLastChild();
      final long second = writer.getNodeKey();
      writer.insertObjectRecordAsFirstChild("m", new NumberValue(1));
      assertSame(writer, writer.insertObjectRecordAsLeftSibling("a", new StringValue("left")));
      writer.moveTo(array);
      writer.insertObjectAsLastChild();
      writer.insertObjectRecordAsFirstChild("m", new NumberValue(2));
      assertSame(writer, writer.insertObjectRecordAsRightSibling("a", new StringValue("right")));
      writer.moveTo(array);
      writer.insertObjectAsLastChild();
      final long last = writer.getNodeKey();
      writer.insertObjectRecordAsFirstChild("m", new NumberValue(3));
      writer.moveTo(last);
      assertSame(writer, writer.insertObjectRecordAsLastChild("a", new StringValue("zuletzt")));
      writer.moveTo(second);
      assertSame(writer, writer.insertObjectRecordAsLastChild("o", new ObjectValue()));
      writer.commit();
    }
    assertEquals(
        "[{\"a\":\"first\"},{\"a\":\"left\",\"m\":1,\"o\":{}},{\"m\":2,\"a\":\"right\"},{\"m\":3,\"a\":\"zuletzt\"}]",
        print());
    checkStatistics("first", "zuletzt", 4);
  }
}
