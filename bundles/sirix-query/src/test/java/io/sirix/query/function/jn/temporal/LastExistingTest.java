package io.sirix.query.function.jn.temporal;

import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.io.IOUtils;
import io.brackit.query.util.serialize.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import io.sirix.JsonTestHelper;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

public final class LastExistingTest {

  private static final Path SIRIX_DB_PATH = JsonTestHelper.PATHS.PATH1.getFile();

  @BeforeEach
  void setup() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  /** OBJECT inserted in rev2 via insertSubtreeAsFirstChild on the first array. */
  private static final long REV2_INSERTED_OBJECT_KEY = SetupRevisions.FUSED
      ? 18L
      : 26L;

  /** "helloo" record — exists in rev1 and rev2, removed in rev3. */
  private static final long HELLOO_KEY = SetupRevisions.FUSED
      ? 8L
      : 11L;

  @Test
  public void test_whenRevisionsAndNodeExists_getRevision() throws IOException {
    try (final var store = BasicJsonDBStore.newBuilder().location(SIRIX_DB_PATH.getParent()).build();
        final var ctx = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {

      SetupRevisions.setupRevisions(ctx, chain);

      final var allTimesQuery = "sdb:revision(jn:last-existing(sdb:select-item(jn:doc('json-path1','mydoc.jn'), "
          + REV2_INSERTED_OBJECT_KEY + ")))";
      final var allTimesSeq = new Query(chain, allTimesQuery).execute(ctx);

      final var buf = IOUtils.createBuffer();
      try (final var serializer = new StringSerializer(buf)) {
        serializer.setFormat(true).serialize(allTimesSeq);
      }

      assertEquals(5L, Long.valueOf(buf.toString()));
    }
  }

  @Test
  public void test_whenNodeDoesNotExistInLastIndexedRevision_getRevision() throws IOException {
    try (final var store = BasicJsonDBStore.newBuilder().location(SIRIX_DB_PATH.getParent()).build();
        final var ctx = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {

      SetupRevisions.setupRevisions(ctx, chain);

      final var allTimesQuery =
          "sdb:revision(jn:last-existing(sdb:select-item(jn:doc('json-path1','mydoc.jn',2), " + HELLOO_KEY + ")))";
      final var allTimesSeq = new Query(chain, allTimesQuery).execute(ctx);

      final var buf = IOUtils.createBuffer();
      try (final var serializer = new StringSerializer(buf)) {
        serializer.setFormat(true).serialize(allTimesSeq);
      }

      assertEquals(3L, Long.valueOf(buf.toString()));
    }
  }

  /**
   * QRY-801 reader ownership (spec/QRY-query-execution.md): every reader a run opens it either yields
   * to its consumer or closes itself. The newest revision no longer holds a removed record, so the
   * probe opened at that revision is rejected and the answer comes from the last revision that holds
   * it - the rejected probe is a reader of the run's own, which the run must close.
   *
   * <p>
   * The oracle is that ownership rule: a call retains exactly the one reader it yields, the item it
   * answers with, however often it is called. A call that kept its rejected probe would add two
   * readers per call to the session and never give them back until the session closes. The answer is
   * asserted as the premise that the rejected-probe branch is the one that ran.
   * </p>
   */
  @Test
  public void repeatedCallsOnARemovedRecordRetainOnlyTheirAnswer() throws IOException {
    try (final var store = BasicJsonDBStore.newBuilder().location(SIRIX_DB_PATH.getParent()).build();
        final var ctx = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {

      SetupRevisions.setupRevisions(ctx, chain);

      final Sequence selected =
          new Query(chain, "sdb:select-item(jn:doc('json-path1','mydoc.jn',2), " + HELLOO_KEY + ")").execute(ctx);
      ctx.bind(new QNm("item"), selected);
      final JsonResourceSession session = store.lookup("json-path1").getDatabase().beginResourceSession("mydoc.jn");
      final int before = session.activeTrxCount();

      for (int call = 1; call <= 3; call++) {
        final Sequence answer =
            new Query(chain, "declare variable $item external; sdb:revision(jn:last-existing($item))").execute(ctx);

        final var buf = IOUtils.createBuffer();
        try (final var serializer = new StringSerializer(buf)) {
          serializer.serialize(answer);
        }

        assertEquals(3L, Long.valueOf(buf.toString().trim()), "call " + call);
        assertEquals(before + call, session.activeTrxCount(), "readers after call " + call);
      }
    }
  }
}
