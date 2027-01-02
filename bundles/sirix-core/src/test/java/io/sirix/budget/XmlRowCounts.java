/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SplittableRandom;

/**
 * Counts what documents of XML cost in the slotted form and in rows: the tables <em>What it costs</em> of docs/ROW_FORM_XML.md.
 *
 * <pre>
 *   XmlRowCounts callgrind|allocation SLOTTED|ROWS RECORDS|PLAYS|MIXED[-LABELS|-HASHES] RECORDS READ|WRITE WARMUP ROUNDS
 * </pre>
 *
 * <p>
 * {@code READ} does {@value #OPERATIONS} operations in a round at keys anywhere in the document, after two revisions with a change on each
 * page; {@code walk} goes once through the whole document and its unit is the node. {@code WRITE} changes one record and commits, and then
 * loads documents. {@code callgrind} has to run under {@code valgrind --tool=callgrind --instr-atstart=no --separate-threads=yes} with
 * {@code -XX:ActiveProcessorCount=1} and writes a dump for each operation; {@code allocation} prints the bytes that the thread allocates.
 * Both print the stored bytes of each write.
 * </p>
 */
public final class XmlRowCounts {

  private static final String RESOURCE = "resource";
  private static final int OPERATIONS = 2_048;
  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  /** One operation: the key names a node of the kind it needs, the cursor stands anywhere. */
  @FunctionalInterface
  private interface Operation {
    long run(XmlNodeReadOnlyTrx cursor, long key);
  }

  private record Work(Operation operation, long[] keys) {
  }

  /** What one commit changes. */
  @FunctionalInterface
  private interface Change {
    void run(XmlNodeTrx writer, int number);
  }

  private final boolean callgrind;
  private final String form;
  private final String data;
  private final int warmup;
  private final int rounds;

  private XmlRowCounts(final String[] arguments) {
    callgrind = arguments[0].equals("callgrind");
    form = arguments[1];
    data = arguments[2];
    warmup = Integer.parseInt(arguments[5]);
    rounds = Integer.parseInt(arguments[6]);
  }

  // ----- The documents

  static String document(final String data, final int records) {
    final Random random = new Random(7);
    final StringBuilder document = new StringBuilder(records * 320);
    document.append("<all>");
    for (int i = 0; i < records; i++) {
      switch (data.split("-")[0]) {
        case "RECORDS" -> record(document, random, i);
        case "PLAYS" -> speech(document, random);
        case "MIXED" -> paragraph(document, random);
        default -> throw new IllegalArgumentException("no data named " + data);
      }
    }
    return document.append("</all>").toString();
  }

  private static void record(final StringBuilder document, final Random random, final int i) {
    document.append("<article key=\"journals/x/").append(i).append("\" mdate=\"2026-0").append(1 + i % 9).append("-1").append(i % 10)
            .append("\">");
    for (int author = -1; author < i % 3; author++) {
      document.append("<author>").append(words(random, 2)).append("</author>");
    }
    document.append("<title>").append(words(random, 7)).append("</title><pages>").append(random.nextInt(900)).append('-')
            .append(900 + random.nextInt(99)).append("</pages><year>").append(1990 + random.nextInt(37)).append("</year><volume>")
            .append(random.nextInt(60)).append("</volume><journal>J. ").append(words(random, 1)).append("</journal></article>\n");
  }

  private static void speech(final StringBuilder document, final Random random) {
    document.append("<SPEECH>\n<SPEAKER>").append(words(random, 1)).append("</SPEAKER>\n");
    for (int line = random.nextInt(6); line >= 0; line--) {
      document.append("<LINE>").append(words(random, 7)).append("</LINE>\n");
    }
    document.append("</SPEECH>\n");
  }

  private static void paragraph(final StringBuilder document, final Random random) {
    document.append("<p>").append(words(random, 12));
    for (int part = random.nextInt(5); part > 0; part--) {
      final String name = random.nextBoolean()
          ? "i"
          : "b";
      document.append(" <").append(name).append('>').append(words(random, 2)).append("</").append(name).append("> ")
              .append(words(random, 9));
    }
    document.append("</p>\n");
  }

  private static String words(final Random random, final int count) {
    final StringBuilder words = new StringBuilder(count * 7);
    for (int word = 0; word < count; word++) {
      if (word > 0) {
        words.append(' ');
      }
      for (int letter = 2 + random.nextInt(7); letter >= 0; letter--) {
        words.append((char) ('a' + random.nextInt(random.nextInt(25) + 1)));
      }
    }
    return words.toString();
  }

  private void load(final Database<XmlResourceSession> database, final String resource, final String document) {
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .maxNumberOfRevisionsToRestore(3)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .useDeweyIDs(data.endsWith("-LABELS"))
                                                 .hashType(data.endsWith("-HASHES")
                                                     ? HashType.ROLLING
                                                     : HashType.NONE)
                                                 .build());
    try (XmlResourceSession session = database.beginResourceSession(resource); XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      writer.commit();
    }
  }

  // ----- Reads

  private static long[] anyOf(final List<Long> from) {
    final SplittableRandom random = new SplittableRandom(20_270_102);
    final long[] keys = new long[OPERATIONS];
    Arrays.setAll(keys, _ -> from.get(random.nextInt(from.size())));
    return keys;
  }

  private static void require(final boolean moved, final long key) {
    if (!moved) {
      throw new IllegalStateException("no such move from " + key);
    }
  }

  private static Map<String, Work> works(final XmlNodeReadOnlyTrx cursor) {
    final Map<NodeKind, List<Long>> byKind = new EnumMap<>(NodeKind.class);
    final List<Long> all = new ArrayList<>();
    final List<Long> withAttributes = new ArrayList<>();
    final List<Long> withChildren = new ArrayList<>();
    for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
      if (!cursor.moveTo(key)) {
        continue;
      }
      all.add(key);
      byKind.computeIfAbsent(cursor.getKind(), _ -> new ArrayList<>()).add(key);
      if (cursor.getAttributeCount() > 0) {
        withAttributes.add(key);
      }
      if (cursor.hasFirstChild() && key != 1) {
        withChildren.add(key);
      }
    }
    final Map<String, Work> works = new LinkedHashMap<>();
    works.put("move", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getNodeKey();
    }, anyOf(all)));
    works.put("links", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getParentKey() + on.getFirstChildKey() + on.getLeftSiblingKey() + on.getRightSiblingKey() + on.getChildCount();
    }, anyOf(withChildren)));
    works.put("name", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getLocalNameKey() + on.getPrefixKey() + on.getURIKey() + on.getPathNodeKey();
    }, anyOf(byKind.get(NodeKind.ELEMENT))));
    works.put("text", new Work((on, key) -> {
      require(on.moveTo(key), key);
      return on.getValue().length();
    }, anyOf(byKind.get(NodeKind.TEXT))));
    works.put("children", new Work((on, key) -> {
      require(on.moveTo(key) && on.moveToFirstChild(), key);
      long sum = 0;
      do {
        sum += on.getNodeKey();
      } while (on.moveToRightSibling());
      return sum;
    }, anyOf(withChildren)));
    if (!withAttributes.isEmpty()) {
      works.put("attributes", new Work((on, key) -> {
        require(on.moveTo(key), key);
        long sum = 0;
        for (int i = on.getAttributeCount() - 1; i >= 0; i--) {
          require(on.moveToAttribute(i), key);
          sum += on.getValue().length() + on.getLocalNameKey();
          require(on.moveTo(key), key);
        }
        return sum;
      }, anyOf(withAttributes)));
    }
    if (cursor.getDeweyID() != null) {
      works.put("label", new Work((on, key) -> {
        require(on.moveTo(key), key);
        return on.getDeweyID().getLevel();
      }, anyOf(all)));
    }
    works.put("record", new Work((on, key) -> {
      final Node node = on.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      return node.getParentKey();
    }, anyOf(all)));
    works.put("walk", new Work((on, _) -> walk(on), new long[] {0}));
    return works;
  }

  /** Every node in document order, with what a serializer asks for. */
  private static long walk(final XmlNodeReadOnlyTrx cursor) {
    cursor.moveToDocumentRoot();
    cursor.moveToFirstChild();
    final long top = cursor.getNodeKey();
    long sum = 0;
    while (true) {
      if (cursor.getKind() == NodeKind.ELEMENT) {
        sum += cursor.getLocalNameKey();
        final long key = cursor.getNodeKey();
        for (int i = 0, attributes = cursor.getAttributeCount(); i < attributes; i++) {
          cursor.moveToAttribute(i);
          sum += cursor.getRawValue().length;
          cursor.moveTo(key);
        }
      } else {
        sum += cursor.getRawValue().length;
      }
      if (cursor.moveToFirstChild()) {
        continue;
      }
      while (!cursor.moveToRightSibling()) {
        cursor.moveToParent();
        if (cursor.getNodeKey() == top) {
          return sum;
        }
      }
    }
  }

  private static long run(final Work work, final XmlNodeReadOnlyTrx cursor) {
    long sum = 0;
    final Operation operation = work.operation;
    for (final long key : work.keys) {
      sum += operation.run(cursor, key);
    }
    return sum;
  }

  private long read(final XmlResourceSession session, final RowUpdateCounts.Pages pages) throws Exception {
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      for (int revision = 0; revision < 2; revision++) {
        for (long key = 100L + revision; key < writer.getMaxNodeKey() - 100; key += PAGE) {
          long text = key;
          while (!writer.moveTo(text) || writer.getKind() != NodeKind.TEXT) {
            text++;
          }
          writer.setValue("changed " + key);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    pages.takeRead();
    long sum = 0;
    try (XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final Map<String, Work> works = works(cursor);
      print("pages-read", "whole", pages.takeRead());
      RowReadCounts.settle(() -> {
        for (int round = 0; round < warmup; round++) {
          for (final Work work : works.values()) {
            run(work, cursor);
          }
        }
      });
      for (final Map.Entry<String, Work> work : works.entrySet()) {
        RowReadCounts.settle(() -> {
          for (int round = 0; round < 10; round++) {
            run(work.getValue(), cursor);
          }
        });
        final long units = work.getKey().equals("walk")
            ? cursor.getMaxNodeKey()
            : OPERATIONS;
        final long before = start();
        for (int round = 0; round < rounds; round++) {
          sum += run(work.getValue(), cursor);
        }
        stop(work.getKey(), before, rounds * units);
      }
    }
    return sum;
  }

  // ----- Writes

  private static List<Long> nodes(final XmlNodeTrx writer, final NodeKind kind) {
    final List<Long> nodes = new ArrayList<>();
    final Random random = new Random(3);
    while (nodes.size() < 256) {
      long key = 1 + random.nextLong(writer.getMaxNodeKey() - 64);
      while (!writer.moveTo(key) || writer.getKind() != kind || kind == NodeKind.ELEMENT && writer.getAttributeCount() > 2) {
        key++;
      }
      nodes.add(key);
    }
    return nodes;
  }

  private void write(final Database<XmlResourceSession> database, final Path file, final String document,
      final RowUpdateCounts.Pages pages) throws Exception {
    final Map<String, Change> changes = new LinkedHashMap<>();
    try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx writer = session.beginNodeTrx()) {
      final List<Long> texts = nodes(writer, NodeKind.TEXT);
      final List<Long> elements = nodes(writer, NodeKind.ELEMENT);
      changes.put("text", (on, number) -> {
        require(on.moveTo(texts.get(number % texts.size())), number);
        on.setValue("another text " + number);
      });
      changes.put("attribute", (on, number) -> {
        require(on.moveTo(elements.get(number % elements.size())), number);
        on.insertAttribute(new QNm("n" + number), "value " + number);
      });
      changes.put("element", (on, number) -> {
        require(on.moveTo(elements.get(number % elements.size())), number);
        on.insertElementAsFirstChild(new QNm("note"));
        on.insertTextAsFirstChild("inserted " + number);
      });
      changes.put("rename", (on, number) -> {
        require(on.moveTo(elements.get(number % elements.size())), number);
        on.setName(new QNm("name" + number % 5));
      });
      int number = 0;
      for (final Map.Entry<String, Change> change : changes.entrySet()) {
        for (int round = 0; round < warmup; round++) {
          change.getValue().run(writer, number++);
          writer.commit();
        }
        pages.takeWritten();
        final long before = start();
        for (int round = 0; round < rounds; round++) {
          change.getValue().run(writer, number++);
          writer.commit();
        }
        stop("commit-" + change.getKey(), before, rounds);
        bytes(RESOURCE, file, pages, "commit-" + change.getKey(), rounds);
      }
    }
    for (int round = 0; round < 4; round++) {
      load(database, "warm" + round, document);
    }
    pages.takeWritten();
    final long before = start();
    load(database, "counted", document);
    stop("load", before, nodesOf(database));
    bytes("counted", file, pages, "load", 1);
  }

  /** What the pages take that were written since: those with the document, those with the shapes, and all others. */
  private void bytes(final String resource, final Path file, final RowUpdateCounts.Pages pages, final String operation, final int units)
      throws IOException {
    final long[] sums = new long[3];
    try (FileChannel data = FileChannel.open(RowUpdateCounts.data(file.resolve("resources").resolve(resource)))) {
      for (final RowUpdateCounts.Written page : pages.takeWritten()) {
        sums[page.holds().equals("data")
            ? 0
            : page.holds().contains("Shape")
                ? 1
                : 2] += RowUpdateCounts.bytes(data, page);
      }
    }
    print("bytes-data", operation, sums[0] / (double) units);
    print("bytes-shapes", operation, sums[1] / (double) units);
    print("bytes-other", operation, sums[2] / (double) units);
  }

  private static long nodesOf(final Database<XmlResourceSession> database) {
    try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
        XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1)) {
      return cursor.getMaxNodeKey();
    }
  }

  // ----- Counting

  private long start() throws Exception {
    if (!callgrind) {
      return RowReadCounts.allocated();
    }
    System.gc();
    RowWriteCounts.control("--instr=on");
    RowWriteCounts.control("--zero");
    return 0;
  }

  private void stop(final String operation, final long before, final long units) throws Exception {
    if (callgrind) {
      RowWriteCounts.control("--dump=" + operation + "/" + units);
      RowWriteCounts.control("--instr=off");
      print("units", operation, units);
    } else {
      print("allocation", operation, (RowReadCounts.allocated() - before) / (double) units);
    }
  }

  private void print(final String what, final String operation, final double count) {
    System.out.println(what + " " + data + " " + form + " " + operation + " " + count);
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 7) {
      throw new IllegalArgumentException("callgrind|allocation SLOTTED|ROWS RECORDS|PLAYS|MIXED[-LABELS|-HASHES] RECORDS READ|WRITE WARMUP ROUNDS");
    }
    final XmlRowCounts counts = new XmlRowCounts(arguments);
    final String document = document(counts.data, Integer.parseInt(arguments[3]));
    final Path directory = Files.createTempDirectory("xml-row-counts");
    final Path file = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    long sum = 0;
    try (AutoCloseable _ = RowReadCounts.form(counts.form);
        RowUpdateCounts.Pages pages = RowUpdateCounts.install();
        Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      counts.load(database, RESOURCE, document);
      if (arguments[4].equals("READ")) {
        try (XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
          sum = counts.read(session, pages);
        }
      } else {
        counts.write(database, file, document, pages);
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
    System.out.println("sum " + sum);
  }
}
