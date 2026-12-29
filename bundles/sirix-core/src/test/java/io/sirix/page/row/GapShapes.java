/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * How many shapes a resource has, and how many would remain if shapes that differ only in the classes of their values
 * were one, or also in the kinds of their values, as a field that is a text here and null there.
 *
 * <pre>
 * GapShapes &lt;database directory&gt; &lt;resource&gt;
 * </pre>
 */
public final class GapShapes {

  private static final int WORDS = 4;

  private GapShapes() {}

  public static void main(final String[] args) throws Exception {
    if (args.length != 2) {
      throw new IllegalArgumentException("usage: GapShapes <database directory> <resource>");
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(Path.of(args[0]).toAbsolutePath());
        JsonResourceSession session = database.beginResourceSession(args[1]);
        JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
      final ShapeTable table = trx.getStorageEngineReader().shapes();
      long records = 0;
      final Map<ByteBuffer, Integer> withoutClass = new HashMap<>();
      final Map<ByteBuffer, Integer> withoutKind = new HashMap<>();
      final Set<ByteBuffer> all = new HashSet<>();
      long recordsWithoutClass = 0;
      long recordsWithoutKind = 0;
      final Map<Integer, Integer> bySize = new HashMap<>();
      for (int shape = 0; shape < table.size(); shape++) {
        final int size = table.records(shape);
        records += size;
        bySize.merge(Integer.highestOneBit(size), 1, Integer::sum);
        all.add(key(table, shape, false, false));
        if (withoutClass.merge(key(table, shape, true, false), 1, Integer::sum) == 1) {
          recordsWithoutClass += size;
        }
        if (withoutKind.merge(key(table, shape, true, true), 1, Integer::sum) == 1) {
          recordsWithoutKind += size;
        }
      }
      System.out.println("shapes " + table.size() + " (different " + all.size() + "), their records " + records);
      System.out.println("one for all classes of a value " + withoutClass.size() + ", records " + recordsWithoutClass);
      System.out.println("and for all kinds of values " + withoutKind.size() + ", records " + recordsWithoutKind);
      System.out.println("shapes by records " + bySize);
    }
    System.exit(0);
  }

  private static ByteBuffer key(final ShapeTable table, final int shape, final boolean anyClass, final boolean anyKind) {
    final int records = table.records(shape);
    final ByteBuffer key = ByteBuffer.allocate(records * 6 * Integer.BYTES);
    final long[] entries = table.entries();
    for (int record = 0; record < records; record++) {
      final int at = table.firstLong(shape) + record * WORDS;
      final long head = entries[at];
      final boolean isValue = ShapeEntry.childCount(entries[at + 3]) == 0;
      key.putInt(anyKind && isValue && ShapeEntry.nameKey(entries[at + 1]) != 0
          ? -1
          : ShapeEntry.kind(head));
      key.putInt(anyClass
          ? 0
          : ShapeEntry.valueClass(head));
      // The names of two paths are different, and a path of a text and of a number under one name are one path.
      key.putInt(anyKind
          ? 0
          : ShapeEntry.pathNodeKey(head));
      key.putInt(ShapeEntry.nameKey(entries[at + 1]));
      key.putInt(ShapeEntry.parent(entries[at + 1]));
      key.putInt(ShapeEntry.childCount(entries[at + 3]));
    }
    return key.flip();
  }
}
