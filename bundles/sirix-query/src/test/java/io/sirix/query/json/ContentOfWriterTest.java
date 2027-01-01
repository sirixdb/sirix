/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/** Which content of an update is copied before it is stored: only what the writer itself reads. */
@Verifies("QRY-951")
final class ContentOfWriterTest {

  private static final QNm NAME = new QNm("q");

  @TempDir
  Path directory;

  private static DArray array(final Sequence... values) {
    return new DArray(List.of(values));
  }

  private static ArrayObject object(final Sequence value) {
    return new ArrayObject(new QNm[] {NAME}, new Sequence[] {value});
  }

  private static JsonDBObject root(final JsonNodeReadOnlyTrx trx, final JsonDBCollection collection) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    return new JsonDBObject(trx, collection);
  }

  @Test
  @DisplayName("content that no writer reads is stored as it is, without a copy")
  void otherContentIsNotCopied() {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var collection = store.create("d", "r", "{\"a\":[1]}");
      final JsonDBObject committed = (JsonDBObject) collection.getDocument("r");
      try (var writer = committed.getResourceSession().beginNodeTrx()) {
        for (final JsonNodeReadOnlyTrx target : List.of(committed.getTrx(), writer)) {
          for (final Sequence content : List.of(new Int32(1), array(), array(new Int32(1)), object(new Int32(1)),
              array(array(), object(array(new Int32(1)))), committed, array(committed), object(committed))) {
            assertSame(content, ContentOfWriter.detached(target, content));
          }
          assertNull(ContentOfWriter.detached(target, null));
        }
        writer.rollback();
      }
    }
  }

  @Test
  @DisplayName("an item that the writer reads is copied, wherever it is in the content")
  void itemsOfTheWriterAreCopied() {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var collection = store.create("d", "r", "{\"a\":[1]}");
      final JsonDBObject committed = (JsonDBObject) collection.getDocument("r");
      try (var writer = committed.getResourceSession().beginNodeTrx()) {
        final JsonDBObject item = root(writer, collection);
        for (final JsonNodeReadOnlyTrx target : List.of(committed.getTrx(), writer)) {
          assertCopied(item, ContentOfWriter.detached(target, item));
        }
        final DArray array = (DArray) ContentOfWriter.detached(writer, array(new Int32(1), array(item)));
        assertEquals("1", array.at(0).toString());
        assertCopied(item, ((DArray) array.at(1)).at(0));
        final ArrayObject object = (ArrayObject) ContentOfWriter.detached(writer, object(object(item)));
        assertCopied(item, ((ArrayObject) object.get(NAME)).get(NAME));
        writer.rollback();
      }
    }
  }

  private static void assertCopied(final Sequence item, final Sequence copy) {
    assertNotSame(item, copy);
    final ArrayObject object = (ArrayObject) copy;
    assertEquals(1, object.len());
    assertEquals("1", ((DArray) object.get(new QNm("a"))).at(0).toString());
  }
}
