/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Counts what a load and a commit cost: the last tables of docs/ROW_FORM_COUNTS.md. It uses the public API only, so that the same
 * source also counts a commit from before there was a second form of a page.
 *
 * <pre>
 *   RowWriteCounts LOAD|ONE|PAGES|TENTH RECORDS|CONTRACTS|OWN_FIELDS|FILE RECORDS WARMUP ROUNDS
 * </pre>
 *
 * <p>
 * {@code LOAD} puts the records into an empty resource and commits them. The others change a number and commit: one, one on each page,
 * or one in every tenth object. {@code FILE} is a file with one JSON object in each line, named by the property {@code row.write.file}.
 * It has to run under {@code valgrind --tool=callgrind --instr-atstart=no --separate-threads=yes} with {@code -XX:ActiveProcessorCount=1}
 * and writes the dump {@code work}. Its last line says how many pages of 1,024 nodes one round writes and how many bytes the store has.
 */
public final class RowWriteCounts {

  private static final String RESOURCE = "resource";
  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  private RowWriteCounts() {}

  private static String document(final String data, final int records) throws IOException {
    return switch (data) {
      case "RECORDS" -> RowReadCounts.document(records);
      case "CONTRACTS" -> contracts(records);
      case "OWN_FIELDS" -> fieldsOfTheirOwn(records);
      case "FILE" -> {
        try (Stream<String> lines = Files.lines(Path.of(System.getProperty("row.write.file")))) {
          yield "[" + String.join(",", lines.limit(records).toList()) + "]";
        }
      }
      default -> throw new IllegalArgumentException("no data named " + data);
    };
  }

  /** One shape for all, each record with a text that no other one has. */
  private static String contracts(final int records) {
    final Random random = new Random(1);
    final String[] states = {"open", "signed", "closed"};
    final StringBuilder document = new StringBuilder(records * 144).append('[');
    for (int i = 0; i < records; i++) {
      document.append(i == 0
          ? "{\"id\":"
          : ",{\"id\":").append(i).append(",\"supplier\":\"S-").append(1_000 + random.nextInt(500));
      document.append("\",\"amount\":").append(random.nextInt(1_000_000)).append(",\"from\":\"2024-");
      document.append(10 + random.nextInt(3)).append('-').append(10 + random.nextInt(18)).append("T00:00:00Z\",\"state\":\"");
      document.append(states[random.nextInt(states.length)]).append("\",\"active\":").append(random.nextBoolean());
      document.append(",\"note\":\"contract ").append(random.nextInt()).append("\"}");
    }
    return document.append(']').toString();
  }

  /** Records with some of 40 fields, others in each, so that rows share no shape. */
  private static String fieldsOfTheirOwn(final int records) {
    final Random random = new Random(2);
    final StringBuilder document = new StringBuilder(records * 176).append('[');
    for (int i = 0; i < records; i++) {
      document.append(i == 0
          ? "{\"id\":"
          : ",{\"id\":").append(i);
      for (int field = 0; field < 40; field++) {
        if (random.nextInt(8) == 0) {
          document.append(",\"f").append(field).append("\":\"").append(Long.toHexString(random.nextLong())).append('"');
        }
      }
      document.append('}');
    }
    return document.append(']').toString();
  }

  private static void load(final Database<JsonResourceSession> database, final String resource, final String document) {
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .maxNumberOfRevisionsToRestore(3)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .build());
    try (JsonResourceSession session = database.beginResourceSession(resource);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  /** The keys of fields with a number: of the first one on each page, or of the first one in every tenth object. */
  private static long[][] changes(final JsonNodeTrx cursor, final String work) {
    final List<Long> numbers = new ArrayList<>();
    final long end = cursor.getMaxNodeKey();
    long wanted = -1;
    int objects = 0;
    for (long key = 1; key <= end; key++) {
      if (!cursor.moveTo(key)) {
        continue;
      }
      final boolean number = cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER;
      if (work.equals("TENTH")) {
        if (cursor.getKind() == NodeKind.OBJECT && objects++ % 10 == 0) {
          wanted = key;
        } else if (number && wanted >= 0) {
          numbers.add(key);
          wanted = -1;
        }
      } else if (number && key / PAGE > wanted) {
        numbers.add(key);
        wanted = key / PAGE;
      }
    }
    final long[] all = numbers.stream().mapToLong(Long::longValue).toArray();
    if (!work.equals("ONE")) {
      return new long[][] {all};
    }
    final long[][] single = new long[all.length][];
    for (int i = 0; i < all.length; i++) {
      single[i] = new long[] {all[i]};
    }
    return single;
  }

  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 5) {
      throw new IllegalArgumentException("LOAD|ONE|PAGES|TENTH RECORDS|CONTRACTS|OWN_FIELDS|FILE RECORDS WARMUP ROUNDS");
    }
    final String work = arguments[0];
    final int warmup = Integer.parseInt(arguments[3]);
    final int rounds = Integer.parseInt(arguments[4]);
    final String document = document(arguments[1], Integer.parseInt(arguments[2]));
    final Path directory = Files.createTempDirectory("row-write-counts");
    final Path file = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      if (work.equals("LOAD")) {
        loads(database, document, warmup, rounds, file);
      } else {
        load(database, RESOURCE, document);
        commits(database, work, warmup, rounds, file);
      }
    }
    Databases.removeDatabase(file);
    Files.delete(directory);
  }

  private static void loads(final Database<JsonResourceSession> database, final String document, final int warmup,
      final int rounds, final Path file) throws IOException, InterruptedException {
    for (int round = 0; round < warmup; round++) {
      load(database, RESOURCE + round, document);
      database.removeResource(RESOURCE + round);
    }
    startCount();
    load(database, "settle", document);
    control("--dump=settle");
    for (int round = 0; round < rounds; round++) {
      load(database, "counted" + round, document);
    }
    control("--dump=work");
    control("--instr=off");
    try (JsonResourceSession session = database.beginResourceSession("counted0");
        JsonNodeTrx cursor = session.beginNodeTrx()) {
      print(cursor.getMaxNodeKey() / PAGE + 1, rounds, size(file) / (rounds + 1));
    }
  }

  private static void commits(final Database<JsonResourceSession> database, final String work, final int warmup,
      final int rounds, final Path file) throws IOException, InterruptedException {
    try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      final long[][] changes = changes(writer, work);
      int next = 0;
      for (int round = 0; round < warmup; round++) {
        change(writer, changes, next++);
      }
      startCount();
      change(writer, changes, next++);
      control("--dump=settle");
      final long before = size(file);
      for (int round = 0; round < rounds; round++) {
        change(writer, changes, next++);
      }
      control("--dump=work");
      control("--instr=off");
      print(work.equals("ONE")
          ? 1
          : writer.getMaxNodeKey() / PAGE + 1, rounds, (size(file) - before) / rounds);
    }
  }

  private static void change(final JsonNodeTrx writer, final long[][] changes, final int number) {
    for (final long key : changes[number % changes.length]) {
      if (!writer.moveTo(key)) {
        throw new IllegalStateException("no node " + key);
      }
      writer.setNumberValue(number);
    }
    writer.commit();
  }

  private static void print(final long pages, final int rounds, final long bytes) {
    System.out.println("pages " + pages + " rounds " + rounds + " bytes " + bytes);
  }

  private static long size(final Path file) throws IOException {
    try (Stream<Path> files = Files.walk(file)) {
      return files.filter(path -> path.getFileName().toString().equals("sirix.data")).mapToLong(path -> {
        try {
          return Files.size(path);
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
      }).sum();
    }
  }

  private static void startCount() throws IOException, InterruptedException {
    System.gc();
    control("--instr=on");
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO()
                                                                                                      .start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
