/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.json;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.counts.CountModel;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-901 on the two bulk import paths: the page assembler and the parallel importer store the
 * exact descendant count of every container they build, on a resource that stores counts, and write
 * no count on a resource that stores none.
 *
 * <p>
 * Both paths write records without the cursor inserts that maintain counts per operation, so a
 * count they do not store themselves stays 0. The expected counts come from
 * {@link io.sirix.counts.CountOracle}, which walks first-child and right-sibling links and never
 * reads a stored count. Every case is checked in the writer's view before the commit, and in every
 * revision after a cold reopen, for the document and its path summary. An oracle that follows the
 * links finds an unlinked document empty and its count of 0 exact, so the number of records is also
 * counted from the input text and compared with the document root's count.
 */
final class BulkImportDescendantCountTest {

  private static final int WORKER_CHUNK_CHARS = 4096;

  @TempDir
  Path temporary;

  static Stream<Arguments> imports() {
    final List<Arguments> cases = new ArrayList<>();
    final String nestedObject =
        "{\"a\":{\"b\":[1,2,{\"c\":null,\"d\":[[],{}]}],\"e\":{}},\"f\":[],\"g\":\"x\",\"h\":2.5}";
    cases.add(Arguments.of("assembler object", 0, nestedObject));
    cases.add(Arguments.of("assembler scalar", 0, "7"));
    cases.add(Arguments.of("assembler empty object", 0, "{}"));
    cases.add(Arguments.of("assembler array", 0, records(300)));
    for (final int workers : new int[] {1, 4}) {
      cases.add(Arguments.of("parallel empty array", workers, "[]"));
      cases.add(Arguments.of("parallel scalars", workers, "[1,\"two\",null,true,[],{}]"));
      // Far more text than one worker chunk holds: containers close in many chunks.
      cases.add(Arguments.of("parallel records", workers, records(4_000)));
      // The parallel entry hands every other top-level shape to the assembler.
      cases.add(Arguments.of("parallel entry, object", workers, nestedObject));
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} workers={1}")
  @MethodSource("imports")
  @DisplayName("TXN-901: a bulk import stores the exact count of every container it builds")
  void bulkImportStoresExactCounts(final String name, final int workers, final String json) throws Exception {
    final Path database = create(true);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
      assertTrue(session.getResourceConfig().hasDescendantCounts());
      load(writer, workers, json);
      CountModel.JSON.assertExact(writer, name + ": writer view");
      writer.moveToDocumentRoot();
      assertEquals(values(json), writer.getDescendantCount(),
          name + ": the document root counts one record for every value of the input");
      assertEquals(values(json), CountModel.JSON.recordsInRevision(writer),
          name + ": every value of the input is reachable from the document root");
      writer.commit();
    }
    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(database, name);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(values(json), reader.getDescendantCount(), name + ": the committed document root");
      // VER-206: the document existed at bootstrap. All assembled records are new.
      assertEquals(1, reader.getLastModifiedRevisionNumber());
      assertEquals(0, reader.getPreviousRevisionNumber());
      final var descendants = new DescendantAxis((JsonNodeReadOnlyTrx) reader);
      while (descendants.hasNext()) {
        descendants.nextLong();
        assertEquals(1, reader.getLastModifiedRevisionNumber());
        assertEquals(-1, reader.getPreviousRevisionNumber());
      }
    }
  }

  @ParameterizedTest(name = "{0} workers={1}")
  @MethodSource("imports")
  @DisplayName("CONF-110: a bulk import into a resource without counts stores none and still refuses the read")
  void bulkImportWithoutCountsStoresNone(final String name, final int workers, final String json) throws Exception {
    final Path withCounts = create(true);
    final Path withoutCounts = create(false);
    final long expectedRecords;
    try (final Database<?> db = CountModel.JSON.open(withCounts);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
      load(writer, workers, json);
      writer.commit();
      expectedRecords = CountModel.JSON.recordsInRevision(writer);
    }
    try (final Database<?> db = CountModel.JSON.open(withoutCounts);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
      assertFalse(session.getResourceConfig().hasDescendantCounts());
      load(writer, workers, json);
      writer.commit();
    }
    Databases.clearGlobalCaches();
    try (final Database<?> db = CountModel.JSON.open(withoutCounts);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(values(json), expectedRecords, name + ": one record for every value of the input");
      assertEquals(expectedRecords, CountModel.JSON.recordsInRevision(reader),
          name + ": the same records are imported with and without counts");
      assertThrows(UnsupportedOperationException.class, reader::getDescendantCount,
          name + ": JAPI-112 refuses the read on the document root");
    }
  }

  private static void load(final JsonNodeTrx writer, final int workers, final String json) {
    if (workers == 0) {
      BulkJsonTreeAssembler.assemble(writer, new StringReader(json));
    } else {
      ParallelBulkJsonImporter.assemble(writer, new StringReader(json), WORKER_CHUNK_CHARS, workers);
    }
  }

  /**
   * The number of records the input makes: one for every JSON value, since an object member and its
   * value are one record. Counted from the parsed text, not from the resource.
   */
  private static long values(final String json) {
    return values(JsonParser.parseString(json));
  }

  private static long values(final JsonElement value) {
    long count = 1;
    if (value.isJsonObject()) {
      for (final Map.Entry<String, JsonElement> member : value.getAsJsonObject().entrySet()) {
        count += values(member.getValue());
      }
    } else if (value.isJsonArray()) {
      for (final JsonElement element : value.getAsJsonArray()) {
        count += values(element);
      }
    }
    return count;
  }

  /** A top-level array of {@code count} records with nested, empty and scalar members. */
  private static String records(final int count) {
    final StringBuilder json = new StringBuilder(count * 64).append('[');
    for (int i = 0; i < count; i++) {
      if (i != 0) {
        json.append(',');
      }
      json.append("{\"k\":")
          .append(i)
          .append(",\"n\":{\"m\":[")
          .append(i)
          .append(",true,{\"z\":null}]},\"e\":[],\"o\":{}}");
    }
    return json.append(']').toString();
  }

  /** A resource the bulk paths accept: no node hashes, no Dewey IDs, no node history. */
  private Path create(final boolean counts) throws Exception {
    final Path directory = Files.createTempDirectory(temporary, counts
        ? "counts"
        : "none");
    return CountModel.JSON.create(directory,
        ResourceConfiguration.newBuilder(CountModel.RESOURCE)
                             .hashKind(HashType.NONE)
                             .descendantCounts(counts)
                             .storageType(StorageType.FILE_CHANNEL)
                             .useDeweyIDs(false)
                             .storeNodeHistory(false)
                             .buildPathSummary(true)
                             .build());
  }
}
