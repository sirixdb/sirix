/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** When two items of stored documents are the same array or object. */
@Verifies("QRY-951")
final class StoredItemIdentityTest {

  /** The array has the same node key in every document of this text. */
  private static final String DOCUMENT = "{\"a\":[1,2,3],\"b\":[1,2,3],\"n\":1}";

  private static volatile boolean answer;

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  private JsonDBCollection collection;

  @BeforeEach
  void create() {
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    collection = store.create("d", "r", DOCUMENT);
  }

  @AfterEach
  void close() {
    store.close();
  }

  private static JsonDBObject object(final JsonNodeReadOnlyTrx trx, final JsonDBCollection collection) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    return new JsonDBObject(trx, collection);
  }

  private static JsonDBArray array(final JsonNodeReadOnlyTrx trx, final JsonDBCollection collection,
      final String name) {
    return (JsonDBArray) object(trx, collection).get(new QNm(name));
  }

  private static void assertSameItem(final Item one, final Item other) {
    assertNotSame(one, other);
    assertEquals(one, other);
    assertEquals(other, one);
    assertEquals(one.hashCode(), other.hashCode());
  }

  private static void assertOtherItem(final Item one, final Item other) {
    assertNotEquals(one, other);
    assertNotEquals(other, one);
  }

  @Test
  @DisplayName("two items of one node are equal, read by one transaction or by two")
  void oneNodeIsOneItem() {
    final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
    try (var one = session.beginNodeReadOnlyTrx(1); var other = session.beginNodeReadOnlyTrx(1)) {
      for (final var second : List.of(one, other)) {
        assertSameItem(object(one, collection), object(second, collection));
        assertSameItem(array(one, collection, "a"), array(second, collection, "a"));
      }
    }
  }

  @Test
  @DisplayName("two nodes of equal content are two items")
  void equalContentIsNoIdentity() {
    final JsonNodeReadOnlyTrx trx = ((JsonDBObject) collection.getDocument("r")).getTrx();
    assertOtherItem(array(trx, collection, "a"), array(trx, collection, "b"));
    assertOtherItem(object(trx, collection), array(trx, collection, "a"));
  }

  @Test
  @DisplayName("an object, the array of its names and the array of its values are three items")
  void namesAndValuesAreOtherItems() {
    final JsonDBObject object = (JsonDBObject) collection.getDocument("r");
    assertSameItem(object.names(), object.names());
    assertSameItem(object.values(), object.values());
    assertOtherItem(object.names(), object.values());
    assertOtherItem(object, object.names());
  }

  @Test
  @DisplayName("a node in two revisions, two resources or two databases is not one item")
  void otherStatesAreOtherItems() {
    final JsonDBObject first = (JsonDBObject) collection.getDocument("r");
    try (JsonNodeTrx writer = first.getResourceSession().beginNodeTrx()) {
      object(writer, collection).replace(new QNm("n"), new Int32(2));
      writer.commit();
    }
    final JsonDBCollection otherDatabase = store.create("d2", "r", DOCUMENT);
    final JsonDBCollection otherResource = store.create("d3", "r3", DOCUMENT);
    for (final JsonDBObject other : List.of((JsonDBObject) collection.getDocument("r", 2),
        (JsonDBObject) otherDatabase.getDocument("r"), (JsonDBObject) otherResource.getDocument("r3"))) {
      assertEquals(first.getNodeKey(), other.getNodeKey());
      assertOtherItem(first, other);
      final JsonDBArray firstArray = (JsonDBArray) first.get(new QNm("a"));
      final JsonDBArray otherArray = (JsonDBArray) other.get(new QNm("a"));
      assertEquals(firstArray.getNodeKey(), otherArray.getNodeKey());
      assertOtherItem(firstArray, otherArray);
    }
  }

  @Test
  @DisplayName("a writer's node is not the node of the revision it builds on, nor of the one it will be")
  void aWritersItemIsAnotherItem() {
    final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
    final JsonDBObject written;
    try (JsonNodeTrx writer = session.beginNodeTrx(); var reader = session.beginNodeReadOnlyTrx(1)) {
      written = object(writer, collection);
      assertSameItem(written, object(writer, collection));
      assertOtherItem(written, object(reader, collection));
      writer.commit();
      try (var published = session.beginNodeReadOnlyTrx(2)) {
        assertOtherItem(written, object(published, collection));
      }
    }
  }

  @Test
  @DisplayName("two slices of one array are equal if their bounds are")
  void slicesCompareTheirBounds() {
    final JsonDBArray array = (JsonDBArray) ((JsonDBObject) collection.getDocument("r")).get(new QNm("a"));
    final Int32 zero = new Int32(0);
    final Int32 two = new Int32(2);
    final Int32 three = new Int32(3);
    assertSameItem(array.range(zero, two), array.range(zero, two));
    assertOtherItem(array.range(zero, two), array.range(zero, three));
    assertOtherItem(array.range(new Int32(1), three), array.range(zero, three));
    assertOtherItem(array, array.range(zero, three));
  }

  @Test
  @DisplayName("items of closed transactions can be compared")
  void closedTransactionsCompare() {
    final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
    final JsonDBObject one;
    final JsonDBObject same;
    try (var reader = session.beginNodeReadOnlyTrx(1)) {
      one = object(reader, collection);
      same = object(reader, collection);
    }
    assertSameItem(one, same);
    assertOtherItem(one, (JsonDBObject) collection.getDocument("r"));
  }

  @Test
  @DisplayName("an item keeps the content of its revision when it is updated")
  void anUpdatedItemKeepsItsState() {
    final JsonDBObject item = (JsonDBObject) collection.getDocument("r");
    try (JsonNodeTrx writer = item.getResourceSession().beginNodeTrx()) {
      item.replace(new QNm("n"), new Int32(2));
      item.insert(new QNm("x"), new Int32(3));
      item.rename(new QNm("b"), new QNm("c"));
      item.remove(new QNm("a"));
      final JsonDBObject written = object(writer, collection);
      assertEquals("2", written.get(new QNm("n")).toString());
      assertEquals("3", written.get(new QNm("x")).toString());
      assertTrue(written.get(new QNm("c")) instanceof JsonDBArray);
      assertNull(written.get(new QNm("a")));

      assertEquals("1", item.get(new QNm("n")).toString());
      assertNull(item.get(new QNm("x")));
      assertNull(item.get(new QNm("c")));
      assertTrue(item.get(new QNm("a")) instanceof JsonDBArray);
      writer.rollback();
    }
  }

  @Test
  @DisplayName("comparing and hashing move no cursor and allocate nothing")
  void comparingCostsNothing() {
    final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
    try (var one = session.beginNodeReadOnlyTrx(1); var other = session.beginNodeReadOnlyTrx(1)) {
      final List<Item> items = List.of(object(one, collection), object(other, collection), array(one, collection, "a"),
          array(other, collection, "a"));
      one.moveToDocumentRoot();
      other.moveToDocumentRoot();
      final ThreadMXBean counter = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      compareAll(items);
      // What a comparison allocates is in every round; what the JVM allocates once for itself is not.
      long fewest = Long.MAX_VALUE;
      for (int round = 0; round < 5; round++) {
        final long before = counter.getThreadAllocatedBytes(thread);
        compareAll(items);
        fewest = Math.min(fewest, counter.getThreadAllocatedBytes(thread) - before);
      }
      assertEquals(0, fewest);
      assertTrue(one.isDocumentRoot() && other.isDocumentRoot());
    }
  }

  private static void compareAll(final List<Item> items) {
    for (int i = 0; i < items.size(); i++) {
      for (int j = 0; j < items.size(); j++) {
        answer ^= items.get(i).equals(items.get(j)) ^ items.get(i).hashCode() == items.get(j).hashCode();
      }
    }
  }
}
