package io.sirix.budget;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.PageKind;
import io.sirix.service.json.serialize.DiffReadCandidates;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309 clause 1 for the computed source where its evidence is page-level (REST-308): unchanged
 * records that share a dirty leaf with an edit are proven equal by their stored slot images without
 * descending (docs/DIFF_READ.md). A record read is one observed positioning, reconciled with the
 * engine's document-visit counter; nothing here is timed.
 */
@Isolated
final class DiffReadSharedLeafWorkBudgetTest {
  @TempDir
  Path directory;

  private static final int[] WIDTHS = {100, 900};

  /** The root value and its two members: what REST-303 and REST-306 emit for every fixture here. */
  private static final int EMITTED = 3;

  /** One edit of the member {@code b} beside the unchanged member {@code a} of width {@code W}. */
  private enum Edit {
    /** {@code {"a":[1..W],"b":0}}; {@code b} becomes 1. */
    VALUE_BESIDE_ARRAY,
    /**
     * {@code {"a":{"m0":0,..,"m<W-1>":0},"b":0}}; {@code b} becomes 1, the name page stays the same.
     */
    VALUE_BESIDE_OBJECT,
    /**
     * {@code {"a":[1..W],"b":0}}; {@code b} is renamed, the name page changes, a's elements carry no
     * name.
     */
    RENAME_BESIDE_ARRAY;

    String document(final int width) {
      final StringBuilder json = new StringBuilder(width * 8).append("{\"a\":");
      if (this == VALUE_BESIDE_OBJECT) {
        json.append('{');
        for (int member = 0; member < width; member++) {
          if (member != 0) {
            json.append(',');
          }
          json.append("\"m").append(member).append("\":0");
        }
        json.append('}');
      } else {
        json.append(numbers(1, width));
      }
      return json.append(",\"b\":0}").toString();
    }

    void apply(final JsonNodeTrx writer) {
      if (this == RENAME_BESIDE_ARRAY) {
        writer.setObjectKeyName("c");
      } else {
        writer.setNumberValue(1);
      }
    }
  }

  static List<Arguments> sharedLeafCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      for (final HashType hash : new HashType[] {HashType.ROLLING, HashType.NONE}) {
        for (final Edit edit : Edit.values()) {
          cases.add(Arguments.of(storage, hash, edit));
        }
      }
    }
    return cases;
  }

  /**
   * REST-309 clause 1 for the computed source: two resources differ only in the width of the
   * unchanged member {@code a}, every record of which shares the first leaf with the edited
   * {@code b}. The same request performs the same number of record reads and returns the same number
   * of records at both widths, with the body of the full comparison.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("sharedLeafCases")
  void unchangedSiblingsOnTheDirtyLeafCostTheSameAtEveryWidth(final StorageType storage, final HashType hash,
      final Edit edit) throws Exception {
    assertWidthIndependence(storage, hash, edit);
  }

  /**
   * The same property when record pages are written with the opt-in chunk-framed body, whose slot
   * images a reader expands chunk by chunk.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("sharedLeafCases")
  void unchangedSiblingsOnTheDirtyLeafCostTheSameAtEveryWidthUnderTheChunkFramedBody(final StorageType storage,
      final HashType hash, final Edit edit) throws Exception {
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(true);
    try {
      final long written = PageKind.chunkedBodiesWritten();
      assertWidthIndependence(storage, hash, edit);
      assertTrue(PageKind.chunkedBodiesWritten() > written,
          "no record page was written chunk-framed, so this case would prove nothing");
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(previous);
    }
  }

  private void assertWidthIndependence(final StorageType storage, final HashType hash, final Edit edit)
      throws Exception {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      final Sample[] computed = new Sample[WIDTHS.length];
      final Sample[] oracle = new Sample[WIDTHS.length];
      for (int i = 0; i < WIDTHS.length; i++) {
        final int width = WIDTHS[i];
        final String resource = "width" + width;
        database.createResource(configuration(resource, hash, storage));
        try (var session = database.beginResourceSession(resource)) {
          final long root = sharedLeaf(session, edit, width);
          computed[i] = read(session, 1, 2, 0, Long.MAX_VALUE, null);
          final long[] bounds = DiffReadFullComparison.bounds(session, 2, root);
          final Sample range = read(session, 1, 2, root, bounds[0], bounds[1], Long.MAX_VALUE, null);
          oracle[i] = new Sample(DiffReadFullComparison.withoutRange(range.text()), range.reads());
          assertEquals(oracle[i].text(), computed[i].text(), "computed and full comparison differ at width " + width);
          assertTrue(oracle[i].reads() > width, "positive control: the full comparison must visit the wide member");
          // REST-302 clause 4: b's value or name is the one updated entry; REST-303: a collapses.
          final JsonObject envelope = computed[i].json().getAsJsonObject("diff");
          assertEquals(1, envelope.get("totalChanges").getAsInt());
          assertEquals(1, envelope.getAsJsonObject("totalChangeCounts").get("updated").getAsInt());
          assertEquals(EMITTED, computed[i].records());
          print(storage + " " + hash + " " + edit + " width " + width + ": reads=" + computed[i].reads() + " records="
              + computed[i].records() + "; full comparison reads=" + oracle[i].reads());
        }
      }
      assertTrue(oracle[1].reads() > oracle[0].reads(),
          "positive control: the full comparison's reads must grow with the width");
      assertEquals(computed[0].records(), computed[1].records(), "REST-309 clause 1: returned records");
      assertEquals(computed[0].reads(), computed[1].reads(),
          "REST-309 clause 1: computed record reads must not grow with the unchanged member on the dirty leaf");
    }
  }

  private static ResourceConfiguration configuration(final String resource, final HashType hash,
      final StorageType storage) {
    return ResourceConfiguration.newBuilder(resource)
                                .hashType(hash)
                                .storageType(storage)
                                .storeDiffs(true)
                                .storeChildCount(true)
                                .build();
  }

  /** Commits the fixture of one width and its edit; returns the root value's key. */
  private static long sharedLeaf(final JsonResourceSession session, final Edit edit, final int width) {
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(edit.document(width)), JsonNodeTrx.Commit.NO);
      writer.commit();
      assertTrue(writer.getMaxNodeKey() < Constants.NDP_NODE_COUNT, "every record must share the first leaf");
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      final long root = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      edit.apply(writer);
      writer.commit();
      return root;
    }
  }

  private record Sample(String text, long reads) {
    JsonObject json() {
      return JsonParser.parseString(text).getAsJsonObject();
    }

    int records() {
      return records(json());
    }

    private static int records(final JsonObject record) {
      int count = 1;
      final JsonElement value = record.get("value");
      if (value != null && value.isJsonArray()) {
        for (final JsonElement child : value.getAsJsonArray()) {
          count += records(child.getAsJsonObject());
        }
      }
      return count;
    }
  }

  /** One diff read; {@code candidates} {@code null} forces the computed source. */
  private static Sample read(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final long root, final long maxLevel, final DiffReadCandidates candidates) throws Exception {
    return read(session, oldRevision, newRevision, root, -1, -1, maxLevel, candidates);
  }

  private static Sample read(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final long root, final long first, final long last, final long maxLevel, final DiffReadCandidates candidates)
      throws Exception {
    final Counter counter = new Counter();
    final DiffReadWork work = new DiffReadWork(() -> false, counter);
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (var before = session.beginNodeReadOnlyTrx(oldRevision);
        var after = session.beginNodeReadOnlyTrx(newRevision)) {
      final WorkReport engine = WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS)
                                           .run(() -> new DiffReadSerializer(before, after, "db",
                                               session.getResourceConfig().getName(), root, false, first, false, last,
                                               false, maxLevel, 5000, 8, false, output, work, candidates).serialize());
      // REST-309 counts a record read as the engine's work counters do; the observer must see each.
      assertEquals(engine.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS), counter.reads,
          "every engine document positioning must be an observed record read");
    }
    return new Sample(output.toString(StandardCharsets.UTF_8), counter.reads);
  }

  /** Off unless {@code -Dsirix.workBudget.print=true}, as for every other figure of this package. */
  private static void print(final String figures) {
    if (Boolean.getBoolean(WorkCapture.PRINT_PROPERTY)) {
      System.out.println("[work-budget] " + figures);
    }
  }

  private static String numbers(final int first, final int count) {
    final StringBuilder json = new StringBuilder(count * 6).append('[');
    for (int value = first; value < first + count; value++) {
      if (value != first) {
        json.append(',');
      }
      json.append(value);
    }
    return json.append(']').toString();
  }

  private static final class Counter implements DiffReadWork.Observer {
    private long reads;

    @Override
    public void recordRead(final long key) {
      reads++;
    }
  }
}
