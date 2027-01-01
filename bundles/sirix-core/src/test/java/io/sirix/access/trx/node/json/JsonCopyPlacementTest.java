/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Copies one node of every kind under its own key to every place of a document. The place decides:
 * below an object stand members, below an array or the document stand values. A member that is an
 * object or an array may stand as a value, without its name; every other mix is refused.
 */
final class JsonCopyPlacementTest {
  /** The nodes to copy, in document order: the value and its members come after 40 other nodes. */
  private static final String SOURCE = "[" + "0,".repeat(40)
      + "{\"mo\":{},\"ma\":[],\"ms\":\"s\",\"mn\":4,\"mb\":true,\"m0\":null},{},[],\"s\",5,false,null]";
  private static final String TARGET = "[{\"o\":{\"x\":1},\"a\":[2],\"n\":3},[4],5,\"t\",null]";

  @TempDir
  Path directory;

  private static boolean isMember(final NodeKind kind) {
    return kind.playsObjectKeyRole();
  }

  private static boolean holdsMembers(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean holdsValues(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY || kind == NodeKind.JSON_DOCUMENT;
  }

  /** The kind the copy has at that place, or null where it cannot stand. */
  private static NodeKind expected(final NodeKind source, final NodeKind parent) {
    if (isMember(source)) {
      if (holdsMembers(parent)) {
        return source;
      }
      if (!holdsValues(parent)) {
        return null;
      }
      return switch (source) {
        case OBJECT_NAMED_OBJECT -> NodeKind.OBJECT;
        case OBJECT_NAMED_ARRAY -> NodeKind.ARRAY;
        default -> null;
      };
    }
    return holdsValues(parent)
        ? source
        : null;
  }

  @Test
  @Verifies("TXN-921")
  void aCopyStandsWhereItsKindMayStand() {
    final Path path = directory.resolve("placement");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("source").build());
      database.createResource(ResourceConfiguration.newBuilder("target").build());
      try (final JsonResourceSession sourceSession = database.beginResourceSession("source");
          final JsonResourceSession targetSession = database.beginResourceSession("target")) {
        load(sourceSession, SOURCE);
        load(targetSession, TARGET);
        int copied = 0;
        int refused = 0;
        try (final JsonNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
            final JsonNodeTrx writer = targetSession.beginNodeTrx()) {
          final long targets = writer.getMaxNodeKey();
          for (long key = 42; key <= source.getMaxNodeKey(); key++) {
            assertTrue(source.moveTo(key));
            for (long anchor = 0; anchor <= targets; anchor++) {
              for (final InsertPosition position : new InsertPosition[] {InsertPosition.AS_FIRST_CHILD,
                  InsertPosition.AS_LEFT_SIBLING, InsertPosition.AS_RIGHT_SIBLING}) {
                if (anchor <= 1 && position != InsertPosition.AS_FIRST_CHILD || anchor == 0) {
                  // The document holds one value, which is there.
                  continue;
                }
                assertTrue(writer.moveTo(anchor));
                final NodeKind parent = position == InsertPosition.AS_FIRST_CHILD
                    ? writer.getKind()
                    : writer.getParentKind();
                final NodeKind kind = expected(source.getKind(), parent);
                final String context = source.getKind() + " " + position + " of " + writer.getKind() + " " + anchor;
                if (kind == null) {
                  final long sequence = writer.getMutationSequence();
                  assertThrows(RuntimeException.class, () -> writer.copyNodeWithKey(source, position), context);
                  assertEquals(anchor, writer.getNodeKey(), context);
                  assertEquals(targets, writer.getMaxNodeKey(), context);
                  assertEquals(sequence, writer.getMutationSequence(), context);
                  refused++;
                } else {
                  writer.copyNodeWithKey(source, position);
                  assertEquals(source.getNodeKey(), writer.getNodeKey(), context);
                  assertEquals(kind, writer.getKind(), context);
                  assertEquals(switch (position) {
                    case AS_LEFT_SIBLING -> writer.getRightSiblingKey();
                    case AS_RIGHT_SIBLING -> writer.getLeftSiblingKey();
                    default -> writer.getParentKey();
                  }, anchor, context);
                  writer.rollback();
                  copied++;
                }
              }
            }
          }
        }
        assertTrue(copied > 100 && refused > 100, copied + " copied, " + refused + " refused");
      }
    }
  }

  private static void load(final JsonResourceSession session, final String document) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }
}
