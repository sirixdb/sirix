/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Counts the whole read of a text through the cursor on held pages, for texts of many lengths and alphabets that a row
 * page packs (FMT-278). It uses nothing that main does not have, so that main and the branch with row pages can be
 * compared: the same records in a store of each.
 *
 * <pre>
 * GapTextReads store &lt;new database&gt;
 * GapTextReads callgrind|allocation &lt;database&gt; &lt;warmup&gt; &lt;fields&gt;
 * </pre>
 */
public final class GapTextReads {

  private static final int[] LENGTHS = {8, 12, 16, 24, 32, 48, 59, 64, 96, 128};
  /** Alphabets with no step, one, two and four. */
  private static final String[] ALPHABETS = {"0123456789", "234567abcdefghijklmnopqrstuvwxyz", "0123456789abcdef",
      "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_", "0123JKLMXYZ_abcdpqrs"};
  private static final int RECORDS = 6_000;
  private static final int READS = 8_000;
  private static final String RESOURCE = "r";
  /** The first of way, bytes, text and equality. */
  private static final int OPERATIONS = Integer.getInteger("gap.operations", 4);

  private GapTextReads() {}

  private static List<String> names() {
    final List<String> names = new ArrayList<>();
    for (int alphabet = 0; alphabet < ALPHABETS.length; alphabet++) {
      for (final int length : LENGTHS) {
        names.add("a" + alphabet + "l" + length);
      }
    }
    // Two thirds of the text are the same in the middle of it.
    names.add("middle");
    names.add("plain");
    names.add("number");
    names.add("decimal");
    return names;
  }

  public static void main(final String[] args) throws Exception {
    final Path path = Path.of(args[1]).toAbsolutePath();
    if (args[0].equals("store")) {
      store(path);
    } else {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
        count(cursor, args[0].equals("callgrind"), Integer.parseInt(args[2]), List.of(args[3].split(",", -1)));
      }
    }
    System.exit(0);
  }

  private static void store(final Path path) throws IOException {
    if (Files.exists(path)) {
      throw new IllegalArgumentException("refusing to overwrite " + path);
    }
    final Random random = new Random(1);
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      json.append(record == 0
          ? "{"
          : ",{");
      for (int alphabet = 0; alphabet < ALPHABETS.length; alphabet++) {
        for (final int length : LENGTHS) {
          json.append("\"a").append(alphabet).append('l').append(length).append("\":\"");
          letters(json, random, ALPHABETS[alphabet], length);
          json.append("\",");
        }
      }
      json.append("\"middle\":\"at://did:plc:");
      letters(json, random, ALPHABETS[1], 24);
      json.append("/app.bsky.feed.post/");
      letters(json, random, ALPHABETS[1], 13);
      json.append("\",\"plain\":\"");
      letters(json, random, ALPHABETS[1], 40 + random.nextInt(40)); // of many lengths, so it is not packed
      json.append("\",\"number\":\"").append(4_000_000_000_000_000_000L + random.nextLong() / 4);
      json.append("\",\"decimal\":").append(random.nextInt(2_000) - 500).append('.').append(1 + random.nextInt(9)).append('}');
    }
    json.append(']');
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.NONE).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()));
      }
    }
  }

  private static void letters(final StringBuilder json, final Random random, final String alphabet, final int length) {
    for (int i = 0; i < length; i++) {
      json.append(alphabet.charAt(random.nextInt(alphabet.length())));
    }
  }

  private static long way(final JsonNodeReadOnlyTrx cursor, final long[] keys) {
    long sum = 0;
    for (final long key : keys) {
      cursor.moveTo(key);
      sum += cursor.getNodeKey();
    }
    return sum;
  }

  private static long bytes(final JsonNodeReadOnlyTrx cursor, final long[] keys) {
    long sum = 0;
    for (final long key : keys) {
      cursor.moveTo(key);
      sum += cursor.getValueBytes().length;
    }
    return sum;
  }

  private static long texts(final JsonNodeReadOnlyTrx cursor, final long[] keys) {
    long sum = 0;
    for (final long key : keys) {
      cursor.moveTo(key);
      sum += cursor.getValue().length();
    }
    return sum;
  }

  private static long equal(final JsonNodeReadOnlyTrx cursor, final long[] keys, final byte[] expected) {
    long sum = 0;
    for (final long key : keys) {
      cursor.moveTo(key);
      sum += cursor.valueEquals(expected)
          ? 1
          : 0;
    }
    return sum;
  }

  private static long run(final JsonNodeReadOnlyTrx cursor, final int operation, final long[] keys,
      final byte[] expected) {
    return switch (operation) {
      case 0 -> way(cursor, keys);
      case 1 -> bytes(cursor, keys);
      case 2 -> texts(cursor, keys);
      default -> equal(cursor, keys, expected);
    };
  }

  private static void count(final JsonNodeReadOnlyTrx cursor, final boolean callgrind, final int warmup,
      final List<String> fields) throws IOException, InterruptedException {
    final Map<String, List<Long>> found = new LinkedHashMap<>();
    (fields.equals(List.of("all"))
        ? names()
        : fields).forEach(name -> found.put(name, new ArrayList<>()));
    for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
      if (cursor.moveTo(key) && (cursor.getKind() == NodeKind.OBJECT_NAMED_STRING
          || cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER)) {
        final List<Long> keys = found.get(cursor.getName().getLocalName());
        if (keys != null && keys.size() < READS) {
          keys.add(key);
        }
      }
    }
    final Map<String, long[]> orders = new LinkedHashMap<>();
    for (final Map.Entry<String, List<Long>> field : found.entrySet()) {
      final List<Long> keys = field.getValue();
      orders.put(field.getKey() + "/scan", keys.stream().mapToLong(Long::longValue).toArray());
      Collections.shuffle(keys, new Random(5));
      orders.put(field.getKey() + "/random", keys.stream().mapToLong(Long::longValue).toArray());
    }
    // Equality is asked with a text of the field, so that the length says nothing.
    final Map<String, byte[]> constants = new LinkedHashMap<>();
    for (final Map.Entry<String, long[]> order : orders.entrySet()) {
      cursor.moveTo(order.getValue()[0]);
      constants.put(order.getKey(), cursor.getValueBytes().clone());
    }
    long sum = 0;
    for (int round = 0; round < warmup; round++) {
      for (final Map.Entry<String, long[]> order : orders.entrySet()) {
        for (int operation = 0; operation < OPERATIONS; operation++) {
          sum += run(cursor, operation, order.getValue(), Objects.requireNonNull(constants.get(order.getKey())));
        }
      }
    }
    final ThreadMXBean thread = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final String[] operations = {"way", "bytes", "text", "equal"};
    if (callgrind) {
      control("--instr=on");
    }
    for (final Map.Entry<String, long[]> order : orders.entrySet()) {
      for (int operation = 0; operation < OPERATIONS; operation++) {
        final long[] keys = order.getValue();
        final byte[] constant = Objects.requireNonNull(constants.get(order.getKey()));
        final String name = order.getKey() + '/' + operations[operation] + '/' + keys.length;
        if (callgrind) {
          sum += run(cursor, operation, keys, constant);
          control("--zero");
        }
        final long before = thread.getCurrentThreadAllocatedBytes();
        sum += run(cursor, operation, keys, constant);
        final long allocated = thread.getCurrentThreadAllocatedBytes() - before;
        if (callgrind) {
          control("--dump=" + name);
        } else {
          System.out.println("allocation " + name + ' ' + allocated / keys.length);
        }
      }
    }
    System.out.println("sum " + sum);
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO().start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
