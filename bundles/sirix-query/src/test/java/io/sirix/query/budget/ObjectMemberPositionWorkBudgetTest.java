/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import io.brackit.query.atomic.Int32;
import io.brackit.query.jdm.Item;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBObject;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Moves of the cursor for the members of a stored object by position. An update of one member asks
 * for the names of all of them in this way, so with a walk from the first member for each position
 * its work would grow with the square of their number.
 */
@Verifies("QRY-950")
final class ObjectMemberPositionWorkBudgetTest {

  private static final int MEMBERS = 500;

  /** A move to the last position, one to its sibling, and one to the member for its item. */
  private static final int MOVES_PER_MEMBER = 4;

  @TempDir
  Path directory;

  private enum Access {
    NAME {
      @Override
      String at(final JsonDBObject object, final int index) {
        return object.name(index).getLocalName();
      }

      @Override
      String expected(final int index) {
        return "k" + index;
      }
    },
    NAME_BY_NUMBER {
      @Override
      String at(final JsonDBObject object, final int index) {
        return object.name(new Int32(index)).getLocalName();
      }

      @Override
      String expected(final int index) {
        return "k" + index;
      }
    },
    VALUE {
      @Override
      String at(final JsonDBObject object, final int index) {
        return ((Item) object.value(index)).toString();
      }

      @Override
      String expected(final int index) {
        return Integer.toString(2 * index);
      }
    },
    VALUE_BY_NUMBER {
      @Override
      String at(final JsonDBObject object, final int index) {
        return ((Item) object.value(new Int32(index))).toString();
      }

      @Override
      String expected(final int index) {
        return Integer.toString(2 * index);
      }
    };

    abstract String at(JsonDBObject object, int index);

    abstract String expected(int index);
  }

  @ParameterizedTest
  @EnumSource(Access.class)
  @DisplayName("the members of an object by position, one after the other, need a constant number of moves each")
  void membersInOrder(final Access access) {
    final StringBuilder text = new StringBuilder("{\"k0\":0");
    for (int i = 1; i < MEMBERS; i++) {
      text.append(",\"k").append(i).append("\":").append(2 * i);
    }
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var collection = store.create("d", "r", text.append('}').toString());
      final JsonNodeReadOnlyTrx reader = ((JsonDBObject) collection.getDocument("r")).getTrx();
      final AtomicLong moves = new AtomicLong();
      final JsonDBObject object = new JsonDBObject(counting(reader, moves), collection);
      moves.set(0);
      for (int i = 0; i < MEMBERS; i++) {
        assertEquals(access.expected(i), access.at(object, i));
      }
      assertTrue(moves.get() <= (long) MOVES_PER_MEMBER * MEMBERS, () -> moves + " moves for " + MEMBERS + " members");

      // the member that was asked for last, as by a caller that wants its name and then its value
      moves.set(0);
      assertEquals(access.expected(MEMBERS - 1), access.at(object, MEMBERS - 1));
      assertTrue(moves.get() <= MOVES_PER_MEMBER, () -> moves + " moves for the same member again");
    }
  }

  private static JsonNodeReadOnlyTrx counting(final JsonNodeReadOnlyTrx reader, final AtomicLong moves) {
    return (JsonNodeReadOnlyTrx) Proxy.newProxyInstance(JsonNodeReadOnlyTrx.class.getClassLoader(),
        new Class<?>[] {JsonNodeReadOnlyTrx.class}, (proxy, method, arguments) -> {
          if (method.getName().startsWith("moveTo")) {
            moves.incrementAndGet();
          }
          try {
            return method.invoke(reader, arguments);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }
}
