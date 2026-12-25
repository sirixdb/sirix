package io.sirix.transfer;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.path.summary.PathStats;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The statistics of the path summary are built again, and follow every later revision (FMT-604).
 */
@Verifies("FMT-604")
class TransferredStatisticsConformanceTest {

  /**
   * Nodes 3 and 7 are the arrays "a", 8 is "b", 4, 5 and 9 are elements, 11 and 13 are the fields
   * "n".
   */
  private static final String DOCUMENT = "[{\"a\":[1,9]},{\"a\":[],\"b\":[5]},{\"n\":7},{\"n\":3}]";
  private static final String A = "/[]/a/[]";
  private static final String B = "/[]/b/[]";
  private static final String N = "/[]/n";

  @TempDir
  Path directory;

  /** What a query can take from the statistics of a class; an unknown bound is {@code null}. */
  private record Known(long count, @Nullable Long sum, @Nullable Long min, @Nullable Long max) {
    static Known of(final long count, final long sum, final long min, final long max) {
      return new Known(count, sum, min, max);
    }
  }

  /** The numbers of every class of the newest revision, in a copy that answers like its source. */
  private Map<String, Known> afterTransfer(final TransferTestSupport.Edit... edits) throws IOException {
    final Path source =
        write(directory.resolve("source"), settings().buildPathStatistics(true).storeNodeHistory(true), edits);
    final Path copy = directory.resolve("copy");
    load(export(source), copy);
    try (var original = Databases.openJsonDatabase(source);
        var imported = Databases.openJsonDatabase(copy);
        var sourceSession = original.beginResourceSession(RESOURCE);
        var copySession = imported.beginResourceSession(RESOURCE)) {
      SameAnswers.assertSame(sourceSession, copySession);
      final Map<String, Known> known = new HashMap<>();
      try (var summary = copySession.openPathSummary(edits.length)) {
        final var axis = new DescendantAxis(summary);
        while (axis.hasNext()) {
          axis.nextLong();
          final PathStats statistics = summary.getPathNode().getStats();
          if (statistics != null) {
            known.put(String.valueOf(summary.getPath()), new Known(statistics.count, statistics.sumDirty
                ? null
                : statistics.sum,
                statistics.minDirty
                    ? null
                    : statistics.min,
                statistics.maxDirty
                    ? null
                    : statistics.max));
          }
        }
      }
      return known;
    }
  }

  @Test
  void valuesThatOnlyGetAnotherNeighbourKeepTheirBounds() throws IOException {
    // Both elements of "a" and both objects around "n" are written again with other links.
    final Map<String, Known> known = afterTransfer(insert(DOCUMENT), (writer, _) -> {
      writer.moveTo(4);
      writer.insertNumberValueAsRightSibling(4);
      writer.moveTo(11);
      writer.insertObjectRecordAsRightSibling("s", new StringValue("text"));
    });

    assertEquals(Known.of(3, 14, 1, 9), known.get(A));
    assertEquals(Known.of(1, 5, 5, 5), known.get(B));
    assertEquals(Known.of(2, 10, 3, 7), known.get(N));
  }

  @Test
  void aChangedValueIsCountedInPlaceOfTheOldOne() throws IOException {
    final Map<String, Known> known = afterTransfer(insert(DOCUMENT), (writer, _) -> {
      writer.moveTo(11);
      writer.setNumberValue(20);
      writer.moveTo(4);
      writer.setNumberValue(30);
    });

    assertEquals(2, requireNonNull(known.get(N)).count());
    assertEquals(23, requireNonNull(known.get(N)).sum());
    assertEquals(39, requireNonNull(known.get(A)).sum());
  }

  /** A boolean counts as 0 or 1. */
  @Test
  void aChangedBooleanIsCountedInPlaceOfTheOldOne() throws IOException {
    final Map<String, Known> known = afterTransfer(insert("[{\"f\":true,\"g\":true},{\"f\":true}]"), (writer, _) -> {
      writer.moveTo(3);
      writer.setBooleanValue(false);
      writer.moveTo(4);
      writer.insertObjectRecordAsRightSibling("s", new StringValue("text"));
    });

    assertEquals(2, requireNonNull(known.get("/[]/f")).count());
    assertEquals(1, requireNonNull(known.get("/[]/f")).sum());
    assertEquals(Known.of(1, 1, 1, 1), known.get("/[]/g"));
  }

  @Test
  void theElementsOfARenamedArrayCountUnderItsNewClass() throws IOException {
    final Map<String, Known> known = afterTransfer(insert(DOCUMENT), (writer, _) -> {
      writer.moveTo(3);
      writer.setObjectKeyName("b");
    });

    assertEquals(0, requireNonNull(known.get(A)).count());
    assertEquals(3, requireNonNull(known.get(B)).count());
    assertEquals(15, requireNonNull(known.get(B)).sum());
  }

  @Test
  void anElementWithANewNeighbourInARenamedArrayCountsUnderItsNewClass() throws IOException {
    final Map<String, Known> known = afterTransfer(insert(DOCUMENT), (writer, _) -> {
      writer.moveTo(3);
      writer.setObjectKeyName("b");
      writer.moveTo(4);
      writer.insertNumberValueAsRightSibling(4);
    });

    assertEquals(0, requireNonNull(known.get(A)).count());
    assertEquals(4, requireNonNull(known.get(B)).count());
    assertEquals(19, requireNonNull(known.get(B)).sum());
  }

  @Test
  void aMovedElementCountsUnderTheClassOfItsNewArray() throws IOException {
    final Map<String, Known> known = afterTransfer(insert(DOCUMENT), (writer, _) -> {
      writer.moveTo(8);
      writer.moveSubtreeToFirstChild(5);
    });

    assertEquals(1, requireNonNull(known.get(A)).count());
    assertEquals(1, requireNonNull(known.get(A)).sum());
    assertEquals(2, requireNonNull(known.get(B)).count());
    assertEquals(14, requireNonNull(known.get(B)).sum());
  }
}
