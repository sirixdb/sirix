/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.lang.management.CompilationMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;
import java.util.regex.Pattern;

import javax.management.ObjectName;

/**
 * Counts what a read costs on pages of today's form and on row pages (FMT-272, <em>Work</em>): the
 * tables of docs/ROW_FORM_BUILD.md. The operations use the public API only, so that the same source
 * also counts a commit from before there was a second form.
 *
 * <pre>
 *   RowReadCounts callgrind|allocation SLOTTED|ROWS VERSIONING RANDOM|NEAR|PAGE|OPEN RECORDS WARMUP BATCHES
 * </pre>
 *
 * <p>
 * {@code RANDOM} goes to nodes anywhere in the store, {@code NEAR} to any of 64 keys in a row, and
 * {@code PAGE} to the nodes of a page in the order of their keys. {@code OPEN} reads one node of each page
 * with empty caches; its unit is the page and its rounds are WARMUP and BATCHES. {@code callgrind} has to run under
 * {@code valgrind --tool=callgrind --instr-atstart=no} and writes a dump for each operation;
 * {@code allocation} prints the bytes that the thread allocates. Two runs of one build differ by up to 5 % with the optimizing compiler, which
 * decides by what it has seen. With {@code -XX:TieredStopAtLevel=1} a count repeats to a few instructions, which compares two builds.
 */
public final class RowReadCounts {

  private static final int WARMUP_PARTS = 4;
  private static final int MOST_ATTEMPTS = 30;
  private static final int ROUNDS_ALONE = 10;
  /** What the diagnostic command says when no compilation runs and none waits. */
  private static final Pattern QUIET =
      Pattern.compile("Current compiles:\\s+C1 compile queue:\\s+Empty(\\s+C2 compile queue:\\s+Empty)?\\s*");

  /** Operations of a batch. */
  static final int OPERATIONS = 2_048;
  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  /** One operation: the key names a node of the kind it needs, the cursor stands anywhere. */
  @FunctionalInterface
  private interface Operation {
    long run(JsonNodeReadOnlyTrx cursor, long key);
  }

  private record Work(Operation operation, long[] keys) {
  }

  private RowReadCounts() {}

  static String document(final int records) {
    final StringBuilder document = new StringBuilder(records * 160).append('[');
    for (int i = 0; i < records; i++) {
      document.append(i == 0
          ? "{\"id\":"
          : ",{\"id\":").append(1_000_000 + i).append(",\"name\":\"record ").append(i);
      document.append("\",\"at\":\"2024-0").append(1 + i % 9).append('-').append(10 + i % 18).append('T');
      document.append(10 + i % 13).append(':').append(10 + i % 49).append(':').append(10 + i % 47).append("Z\"");
      document.append(",\"open\":").append((i & 1) == 0).append(",\"none\":null,\"part\":{\"count\":").append(i % 31);
      document.append("},\"list\":[").append(i % 997).append(",\"tag ").append(i % 7).append("\",true,null]}");
    }
    return document.append(']').toString();
  }

  static void write(final Path file, final VersioningType versioning, final int records) {
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document(records)));
        // Two more revisions with a change on every page, so that the pages have fragments.
        for (int revision = 0; revision < 2; revision++) {
          for (long key = 100L + revision; key < writer.getMaxNodeKey(); key += PAGE) {
            long text = key;
            while (!writer.moveTo(text) || writer.getKind() != NodeKind.OBJECT_NAMED_STRING) {
              text++;
            }
            writer.setStringValue("changed " + key);
          }
          writer.commit();
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  private static long[] keys(final List<Long> from, final String order) {
    final SplittableRandom random = new SplittableRandom(20_261_229);
    final long[] keys = new long[OPERATIONS];
    if (order.equals("RANDOM")) {
      Arrays.setAll(keys, _ -> from.get(random.nextInt(from.size())));
      return keys;
    }
    // A page from the middle, without its end, whose neighbours are on the next page.
    final long first = from.get(from.size() / 2) / PAGE * PAGE;
    final long start = order.equals("NEAR")
        ? first + 7 * Long.SIZE
        : first;
    final int span = order.equals("NEAR")
        ? Long.SIZE
        : PAGE - 64;
    final long[] near = from.stream().mapToLong(Long::longValue).filter(k -> k >= start && k < start + span).toArray();
    Arrays.setAll(keys, i -> near[order.equals("NEAR")
        ? random.nextInt(near.length)
        : i % near.length]);
    return keys;
  }

  private static void require(final boolean moved, final long key) {
    if (!moved) {
      throw new IllegalStateException("no such move from " + key);
    }
  }

  private static Map<String, Work> works(final JsonNodeReadOnlyTrx cursor, final String order) {
    final Map<NodeKind, List<Long>> byKind = new EnumMap<>(NodeKind.class);
    final List<Long> all = new ArrayList<>();
    final List<Long> times = new ArrayList<>();
    final List<Long> names = new ArrayList<>();
    for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
      require(cursor.moveTo(key), key);
      all.add(key);
      byKind.computeIfAbsent(cursor.getKind(), _ -> new ArrayList<>()).add(key);
      if (cursor.getKind() == NodeKind.OBJECT_NAMED_STRING) {
        (cursor.getValue().startsWith("2024-")
            ? times
            : names).add(key);
      }
    }
    // The document has one plain array, whose key says nothing about an order.
    byKind.remove(NodeKind.ARRAY);
    final Map<String, Work> works = new LinkedHashMap<>();
    works.put("nothing", new Work((_, key) -> key, keys(all, order)));
    final Operation move = (on, key) -> {
      require(on.moveTo(key), key);
      return on.getNodeKey();
    };
    works.put("move", new Work(move, keys(all, order)));
    byKind.forEach((kind, keys) -> works.put("move:" + kind, new Work(move, keys(keys, order))));
    works.put("links", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getParentKey() + on.getFirstChildKey() + on.getLeftSiblingKey() + on.getRightSiblingKey()
          + on.getChildCount() + on.getPreviousRevisionNumber() + on.getLastModifiedRevisionNumber();
    }, keys(all, order)));
    final long[] fields = keys(names, order);
    works.put("name", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getNameKey() + on.getPathNodeKey();
    }, fields));
    final Operation text = (on, key) -> {
      require(on.moveTo(key), key);
      return on.getValue().length();
    };
    works.put("text", new Work(text, fields));
    works.put("time", new Work(text, keys(times, order)));
    works.put("number", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getNumberValue().intValue();
    }, keys(byKind.get(NodeKind.OBJECT_NAMED_NUMBER), order)));
    works.put("fields", new Work((on, key) -> {
      require(on.moveTo(key) && on.moveToFirstChild(), key);
      long sum = 0;
      do {
        sum += on.getNodeKey();
      } while (on.moveToRightSibling());
      return sum;
    }, keys(byKind.get(NodeKind.OBJECT), order)));
    works.put("record", new Work((on, key) -> {
      final ImmutableNode node = on.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      return node.getParentKey();
    }, keys(all, order)));
    // A copy of a slot reads the page for each question; whoever keeps it has to unbind it, as the writer does.
    works.put("record-kept", new Work((on, key) -> {
      final ImmutableNode node = on.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      if (node instanceof FlyweightNode copy && copy.isBound()) {
        copy.unbind();
      }
      return node.getParentKey();
    }, keys(all, order)));
    // A copy with another field read than a link, for each kind of place where a page of rows has one.
    works.put("record-previous", copy(Node::getPreviousRevisionNumber, keys(all, order)));
    works.put("record-changed", copy(Node::getLastModifiedRevisionNumber, keys(all, order)));
    works.put("record-name", copy(node -> ((NameNode) node).getPathNodeKey(), fields));
    works.put("record-text", copy(node -> ((ValueNode) node).getRawValue().length, fields));
    works.put("record-time", copy(node -> ((ValueNode) node).getRawValue().length, keys(times, order)));
    works.put("record-number", copy(node -> ((NumericValueNode) node).getValue().intValue(),
        keys(byKind.get(NodeKind.OBJECT_NAMED_NUMBER), order)));
    works.put("record-boolean", copy(node -> ((ObjectNamedBooleanNode) node).getValue()
        ? 1
        : 0, keys(byKind.get(NodeKind.OBJECT_NAMED_BOOLEAN), order)));
    works.put("record-children", copy(node -> ((StructNode) node).getChildCount(),
        keys(byKind.get(NodeKind.OBJECT), order)));
    return works;
  }

  private static Work copy(final ToLongFunction<Node> field, final long[] keys) {
    return new Work((on, key) -> field.applyAsLong(
        (Node) on.getStorageEngineReader().<DataRecord>getRecord(key, IndexType.DOCUMENT, -1)), keys);
  }

  private static long run(final Work work, final JsonNodeReadOnlyTrx cursor) {
    long sum = 0;
    final Operation operation = work.operation;
    for (final long key : work.keys) {
      sum += operation.run(cursor, key);
    }
    return sum;
  }

  /** Read every page of the document with cold caches, one node of each. The unit is the page. */
  private static long open(final JsonResourceSession session, final int pages) {
    Databases.clearGlobalCaches();
    long sum = 0;
    try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      for (int page = 0; page < pages; page++) {
        require(cursor.moveTo((long) page * PAGE + 100), page);
        sum += cursor.getParentKey();
      }
    }
    return sum;
  }

  private static long openEveryPage(final JsonResourceSession session, final int pages, final String[] arguments,
      final boolean callgrind, final int warmup, final int batches) throws Exception {
    long sum = 0;
    settle(() -> {
      for (int round = 0; round < warmup; round++) {
        open(session, pages);
      }
    });
    if (callgrind) {
      System.gc();
      control("--instr=on");
      sum += open(session, pages);
      control("--dump=warm"); // zero would leave what the compiler thread has done so far in the count
    }
    final long before = allocated();
    for (int batch = 0; batch < batches; batch++) {
      sum += open(session, pages);
    }
    if (callgrind) {
      control("--dump=open/" + batches * pages);
      control("--instr=off");
    } else {
      print(arguments, "open", (allocated() - before) / (double) (batches * pages));
    }
    return sum;
  }

  /** By name, for this class is also compiled against commits that have no rows. All their pages are slotted. */
  static AutoCloseable form(final String form) throws ReflectiveOperationException {
    final Class<?> forms;
    try {
      forms = Class.forName("io.sirix.page.ForcedForms");
    } catch (final ClassNotFoundException e) {
      if (form.equals("ROWS")) {
        throw e;
      }
      return () -> {};
    }
    return (AutoCloseable) forms.getMethod(form.toLowerCase(Locale.ROOT)).invoke(null);
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 7) {
      throw new IllegalArgumentException(
          "callgrind|allocation SLOTTED|ROWS VERSIONING RANDOM|NEAR|PAGE|OPEN RECORDS WARMUP BATCHES");
    }
    final boolean callgrind = arguments[0].equals("callgrind");
    final VersioningType versioning = VersioningType.valueOf(arguments[2]);
    final int warmup = Integer.parseInt(arguments[5]);
    final int batches = Integer.parseInt(arguments[6]);
    final Path directory = Files.createTempDirectory("row-read-counts");
    final Path file = directory.resolve("db");
    try (final AutoCloseable _ = form(arguments[1])) {
      write(file, versioning, Integer.parseInt(arguments[4]));
    }
    long sum = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final int pages = (int) (cursor.getMaxNodeKey() / PAGE);
      final Map<String, Work> works = arguments[3].equals("OPEN")
          ? Map.of("nothing", new Work((_, key) -> key, new long[OPERATIONS]))
          : works(cursor, arguments[3]);
      for (int part = 0; part < WARMUP_PARTS; part++) {
        settle(() -> {
          for (int round = 0; round < warmup / WARMUP_PARTS; round++) {
            for (final Work work : works.values()) {
              run(work, cursor);
            }
          }
        });
      }
      if (callgrind) {
        // The first round with instrumentation also pays for starting the control process.
        control("--instr=on");
        sum += run(works.get("nothing"), cursor);
        control("--dump=settle");
        control("--instr=off");
      }
      for (final Map.Entry<String, Work> work : works.entrySet()) {
        if (arguments[3].equals("OPEN")) {
          break;
        }
        settle(() -> {
          for (int round = 0; round < ROUNDS_ALONE; round++) {
            run(work.getValue(), cursor);
          }
        });
        if (callgrind) {
          System.gc();
          final long collections = collections();
          control("--instr=on");
          // The simulated caches start empty; what fills them belongs to no operation.
          sum += run(work.getValue(), cursor);
          control("--dump=warm"); // zero would leave what the compiler thread has done so far in the count
          final long compilation = compilation();
          for (int batch = 0; batch < batches; batch++) {
            sum += run(work.getValue(), cursor);
          }
          requireNoCompilation(compilation, work.getKey());
          control("--dump=" + work.getKey());
          control("--instr=off");
          if (collections() != collections) {
            throw new IllegalStateException("the garbage collector ran while " + work.getKey() + " was counted");
          }
        } else {
          final long before = allocated();
          for (int batch = 0; batch < batches; batch++) {
            sum += run(work.getValue(), cursor);
          }
          print(arguments, work.getKey(), (allocated() - before) / (double) ((long) batches * OPERATIONS));
        }
      }
      if (arguments[3].equals("OPEN")) {
        sum += openEveryPage(session, pages, arguments, callgrind, warmup, batches);
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
    System.out.println("sum " + sum);
  }

  private static void print(final String[] arguments, final String operation, final double bytes) {
    System.out.println("allocation " + String.join(" ", arguments[1], arguments[2], arguments[3]) + " " + operation
        + " " + bytes);
  }

  static long allocated() {
    return ((ThreadMXBean) ManagementFactory.getThreadMXBean()).getCurrentThreadAllocatedBytes();
  }

  /** Some rounds of what is counted. */
  @FunctionalInterface
  interface Rounds {
    void run() throws Exception;
  }

  /**
   * Run until the compiler makes nothing more of it. Under valgrind a compilation takes many seconds, and on one processor the
   * thread that runs the operations leaves little of it to the compiler. Without waiting, a count has a part in which
   * code of the first compiler still runs, and that part is another one in each process.
   */
  static void settle(final Rounds rounds) throws Exception {
    final CompilationMXBean compiler = ManagementFactory.getCompilationMXBean();
    long before;
    int attempts = 0;
    do {
      before = compiler.getTotalCompilationTime();
      rounds.run();
      while (compiles()) {
        Thread.sleep(50);
      }
      attempts++;
    } while (compiler.getTotalCompilationTime() != before && attempts < MOST_ATTEMPTS);
  }

  private static boolean compiles() throws Exception {
    final String queues = (String) ManagementFactory.getPlatformMBeanServer()
                                                    .invoke(
                                                        new ObjectName("com.sun.management:type=DiagnosticCommand"),
                                                        "compilerQueue", null, null);
    return !QUIET.matcher(queues.substring(Math.max(0, queues.indexOf("Current compiles:")))).matches();
  }

  /** Time that the compiler has used. When a count changes it, the count has a part in other code. */
  static long compilation() {
    return ManagementFactory.getCompilationMXBean().getTotalCompilationTime();
  }

  static void requireNoCompilation(final long before, final String operation) {
    if (compilation() != before) {
      System.out.println("compiled while " + operation + " was counted");
    }
  }

  static long collections() {
    long collections = 0;
    for (final GarbageCollectorMXBean collector : ManagementFactory.getGarbageCollectorMXBeans()) {
      collections += collector.getCollectionCount();
    }
    return collections;
  }

  static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO()
                                                                                                      .start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
