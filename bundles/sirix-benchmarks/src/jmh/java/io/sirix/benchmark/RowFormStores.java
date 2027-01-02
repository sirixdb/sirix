/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.bench.bitemporal.BitemporalQueries;
import io.sirix.query.bench.clickbench.ClickBenchQueries;
import io.sirix.query.bench.clickbench.ClickBenchSchema;
import io.sirix.query.bench.jsonbench.JsonBenchQueries;
import io.sirix.query.bench.jsonbench.JsonBenchSchema;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.brackit.query.Query;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The stores and queries of {@link RowFormBenchmark}. It uses only API that a commit without row pages has too, so the same source is
 * built against either.
 *
 * <pre>
 *   RowFormStores records DIRECTORY RECORDS             the store that nodes are read from and committed to
 *   RowFormStores answers CLICKBENCH|JSONBENCH|SH1 STORE  a line for each query, to compare the arms
 * </pre>
 */
public final class RowFormStores {

  static final String RESOURCE = "resource";
  static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  private RowFormStores() {}

  /** Records with a value of each kind, a nested object and an array. */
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

  /**
   * Contracts, one shape for all, each with a note that no other one has. Rows take a tenth less than slots here, so this is the load in
   * which the choice of the form costs most.
   */
  static String contracts(final int records) {
    final Random random = new Random(1);
    final String[] states = {"open", "signed", "closed"};
    final StringBuilder document = new StringBuilder(records * 144).append('[');
    for (int i = 0; i < records; i++) {
      document.append(i == 0
          ? "{\"id\":"
          : ",{\"id\":").append(i).append(",\"supplier\":\"S-").append(1_000 + random.nextInt(500));
      document.append("\",\"amount\":").append(random.nextInt(1_000_000)).append(",\"from\":\"2024-").append(10 + random.nextInt(3));
      document.append('-').append(10 + random.nextInt(18)).append("T00:00:00Z\",\"state\":\"");
      document.append(states[random.nextInt(states.length)]).append("\",\"active\":").append(random.nextBoolean());
      document.append(",\"note\":\"contract ").append(random.nextInt()).append("\"}");
    }
    return document.append(']').toString();
  }

  /** Records with some of 40 fields, others in each, so that rows share no shape and the pages stay slotted. */
  static String fieldsOfTheirOwn(final int records) {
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

  static void create(final Database<JsonResourceSession> database, final String resource) {
    // The storage is named because its default differs between platforms.
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .maxNumberOfRevisionsToRestore(3)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .build());
  }

  private static void write(final Path location, final int records) {
    Databases.createJsonDatabase(new DatabaseConfiguration(location));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      create(database, RESOURCE);
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document(records)), JsonNodeTrx.Commit.NO);
        writer.commit();
        // Two more revisions with a change on every page, so that the pages have fragments.
        for (int revision = 0; revision < 2; revision++) {
          for (final long key : aNumberOfEachPage(writer)) {
            writer.moveTo(key);
            writer.setNumberValue(revision);
          }
          writer.commit();
        }
      }
    }
  }

  /** The key of the first field with a number on each page that has one. */
  static long[] aNumberOfEachPage(final JsonNodeReadOnlyTrx cursor) {
    final List<Long> keys = new ArrayList<>();
    for (long page = 0; page <= cursor.getMaxNodeKey(); page += PAGE) {
      long key = Math.max(page, 1);
      final long end = Math.min(page + PAGE - 1, cursor.getMaxNodeKey());
      while (key <= end && !(cursor.moveTo(key) && cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER)) {
        key++;
      }
      if (key <= end) {
        keys.add(key);
      }
    }
    return keys.stream().mapToLong(Long::longValue).toArray();
  }

  /** The queries of a workload by their numbers. */
  static Map<Integer, String> queries(final String workload) {
    final Map<Integer, String> queries = new LinkedHashMap<>();
    switch (workload) {
      case "SH1" -> BitemporalQueries.all().forEach(query -> queries.put(query.index(), query.text()));
      case "CLICKBENCH" ->
        ClickBenchQueries.all()
                         .forEach(query -> queries.put(query.index(), ClickBenchQueries.wrap(ClickBenchSchema.DATABASE,
                             ClickBenchSchema.RESOURCE, query.jsoniq())));
      case "JSONBENCH" ->
        JsonBenchQueries.all()
                        .forEach(query -> queries.put(query.index(),
                            JsonBenchQueries.wrap(JsonBenchSchema.DATABASE, JsonBenchSchema.RESOURCE, query.jsoniq())));
      default -> throw new IllegalArgumentException("unknown workload " + workload);
    }
    return queries;
  }

  /** With a chain of its own, because the executor of a chain keeps the results of the queries it has answered. */
  static String answer(final BasicJsonDBStore store, final SirixQueryContext context, final String query)
      throws IOException {
    final StringWriter text = new StringWriter();
    try (SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        PrintWriter out = new PrintWriter(text)) {
      new SirixStringSerializer(out).serialize(new Query(chain, query).execute(context));
    }
    return text.toString();
  }

  static void delete(final Path root) throws IOException {
    if (!Files.exists(root)) {
      return;
    }
    final List<Path> paths;
    try (Stream<Path> walk = Files.walk(root)) {
      paths = walk.collect(Collectors.toList());
    }
    for (int i = paths.size() - 1; i >= 0; i--) {
      Files.delete(paths.get(i));
    }
  }

  private static void answers(final String workload, final Path location) throws IOException {
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      for (final Map.Entry<Integer, String> query : queries(workload).entrySet()) {
        final String answer = answer(store, context, query.getValue());
        System.out.printf("answer %s %d %08x %d%n", workload, query.getKey(), answer.hashCode(), answer.length());
      }
    }
  }

  public static void main(final String[] arguments) throws IOException {
    if (arguments.length != 3) {
      throw new IllegalArgumentException("records DIRECTORY RECORDS | answers CLICKBENCH|JSONBENCH|SH1 STORE");
    }
    switch (arguments[0]) {
      case "records" -> write(Path.of(arguments[1]), Integer.parseInt(arguments[2]));
      case "answers" -> answers(arguments[1], Path.of(arguments[2]));
      default -> throw new IllegalArgumentException("unknown command " + arguments[0]);
    }
    System.exit(0);
  }
}
