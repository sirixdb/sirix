package io.sirix.budget;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.DiffReadCandidates;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-306/308 and SDV-123: exact runs over a growing unchanged suffix, without a timing assertion.
 */
@Isolated
final class DiffReadFixedPositionRunWorkBudgetTest {
  @TempDir
  Path directory;

  private static final int ENTRIES = 10;
  private static final int LAST_CHANGED = 64;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void sameChangesInThePrefixDoNotVisitTheGrowingUnchangedSuffix(final boolean delete) throws Exception {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      final long[] recordedReads = new long[2];
      final long[] computedReads = new long[2];
      final int[] widths = {1000, 10000};
      for (int i = 0; i < widths.length; i++) {
        final int width = widths[i];
        final String resource = "width" + width;
        database.createResource(ResourceConfiguration.newBuilder(resource)
                                                     .hashType(HashType.ROLLING)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .storeDiffs(true)
                                                     .build());
        try (var session = database.beginResourceSession(resource)) {
          final long root = revisions(session, width, delete);
          final long[] whole = {-1, -1};
          final Sample recorded = read(session, 0, whole, true);
          final Sample computed = read(session, 0, whole, false);
          // Positive control: an independent full endpoint comparison of the same root.
          final Sample oracle = read(session, root, DiffReadFullComparison.bounds(session, 2, root), false);
          final byte[] expected = DiffReadFullComparison.withoutRange(new String(oracle.body, StandardCharsets.UTF_8))
                                                        .getBytes(StandardCharsets.UTF_8);
          assertArrayEquals(expected, recorded.body);
          assertArrayEquals(expected, computed.body);
          assertTrue(oracle.reads > width, "comparison control must actually visit the wide list");
          final JsonObject response =
              JsonParser.parseString(new String(recorded.body, StandardCharsets.UTF_8)).getAsJsonObject();
          assertEquals(ENTRIES, response.getAsJsonObject("diff").get("totalChanges").getAsInt());
          final var children = response.getAsJsonArray("value");
          final var suffix = children.get(children.size() - 1).getAsJsonObject().getAsJsonObject("metadata");
          assertEquals("unchanged-run", suffix.get("kind").getAsString());
          assertEquals(width - LAST_CHANGED - 1, suffix.get("runLength").getAsLong());
          // Each unchanged object has a different array width. Its size is the object, two named
          // children and the array's own elements. Exact run weight is not inferred from one sample.
          long suffixSize = 0;
          for (int index = LAST_CHANGED + 1; index < width; index++) {
            suffixSize += 3 + index % 4 + 1;
          }
          assertEquals(suffixSize, suffix.get("size").getAsLong());
          recordedReads[i] = recorded.reads;
          computedReads[i] = computed.reads;
        }
      }
      assertEquals(recordedReads[0], recordedReads[1], "recorded work must not grow with the unchanged suffix");
      assertEquals(computedReads[0], computedReads[1], "computed work must not grow with the unchanged suffix");
    }
  }

  private static long revisions(final JsonResourceSession session, final int width, final boolean delete) {
    final StringBuilder json = new StringBuilder(width * 32).append('[');
    for (int i = 0; i < width; i++) {
      if (i != 0) {
        json.append(',');
      }
      json.append("{\"a\":0,\"b\":[");
      for (int j = 0; j <= i % 4; j++) {
        if (j != 0) {
          json.append(',');
        }
        json.append(j);
      }
      json.append("]}");
    }
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      final long root = writer.getNodeKey();
      for (int i = 0; i < ENTRIES; i++) {
        assertTrue(writer.moveTo(root));
        assertTrue(writer.moveToFirstChild());
        for (int sibling = 0; sibling < i * 7 + 1; sibling++) {
          assertTrue(writer.moveToRightSibling());
        }
        assertTrue(writer.moveToFirstChild());
        if (delete) {
          writer.remove();
        } else {
          writer.setNumberValue(-i - 1);
        }
      }
      writer.commit();
      return root;
    }
  }

  private record Sample(byte[] body, long reads) {
  }

  private static Sample read(final JsonResourceSession session, final long root, final long[] range,
      final boolean recorded) throws Exception {
    final Counter counter = new Counter();
    final DiffReadWork work = new DiffReadWork(() -> false, counter);
    final DiffReadCandidates candidates;
    if (recorded) {
      final ResourceConfiguration config = session.getResourceConfig();
      final Path file = config.getResource()
                              .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                              .resolve("diffFromRev1toRev2.json");
      candidates = new DiffReadCandidates();
      candidates.addStep(
          JsonDiffSidecar.read(file, config.getName(), config.getIncarnationId(), 1, 2, config.areDeweyIDsStored)
                         .getAsJsonArray("diffs"));
    } else {
      candidates = null;
    }
    final var output = new ByteArrayOutputStream();
    try (var before = session.beginNodeReadOnlyTrx(1); var after = session.beginNodeReadOnlyTrx(2)) {
      new DiffReadSerializer(before, after, "db", session.getResourceConfig().getName(), root, false, range[0], false,
          range[1], false, Long.MAX_VALUE, 5000, 8, false, output, work, candidates).serialize();
    }
    return new Sample(output.toByteArray(), counter.reads);
  }

  private static final class Counter implements DiffReadWork.Observer {
    private long reads;

    @Override
    public void recordRead(final long key) {
      reads++;
    }
  }
}
