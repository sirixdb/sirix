package io.sirix.query.function;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.ResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-310, rule 6: the commit of an import succeeds and the close of its write transaction fails.
 * The function answers with the stored revision, so nobody imports the document a second time.
 */
@Isolated
@Timeout(60)
@Verifies("JAPI-310")
@Verifies("TXN-307")
final class ImportCloseFailureTest {

  @TempDir
  Path directory;

  @BeforeEach
  void installFaults() throws IOException {
    FaultInjectingStorage.install(directory.toRealPath());
  }

  @AfterEach
  void removeFaults() {
    FaultInjectingStorage.uninstall();
  }

  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  void jsonImportAnswersWithTheStoredRevision(final Point point) {
    try (
        final var store =
            BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      store.create("versions", "doc", "[1]");
      FaultInjectingStorage.failInCloseAfterCommitOf("doc", point);

      final var stored =
          assertInstanceOf(JsonDBItem.class, new Query(chain, "jn:import('versions','doc','[1,2]')").evaluate(context));

      assertEquals(2, stored.getTrx().getRevisionNumber());
      assertStoredOnce(stored.getTrx().getResourceSession(), 2);
      new Query(chain, "jn:import('versions','doc','[1,2,3]')").evaluate(context);
      assertStoredOnce(stored.getTrx().getResourceSession(), 3);
    }
  }

  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  void xmlImportAnswersWithTheStoredRevision(final Point point) {
    try (
        final var store =
            BasicXmlDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      store.create("versions", "doc", new DocumentParser("<l><p>alpha</p></l>"));
      FaultInjectingStorage.failInCloseAfterCommitOf("doc", point);

      final var stored = assertInstanceOf(XmlDBNode.class,
          new Query(chain, "xn:import('versions','doc','<l><p>alpha</p><p>beta</p></l>')").evaluate(context));

      assertEquals(2, stored.getTrx().getRevisionNumber());
      assertStoredOnce(stored.getTrx().getResourceSession(), 2);
      new Query(chain, "xn:import('versions','doc','<l><p>beta</p></l>')").evaluate(context);
      assertStoredOnce(stored.getTrx().getResourceSession(), 3);
    }
  }

  private static void assertStoredOnce(final ResourceSession<?, ?> session, final int revisions) {
    assertTrue(FaultInjectingStorage.hasFailedInWriter(), "the close was never reached");
    assertEquals(revisions, session.getMostRecentRevisionNumber());
    assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
  }
}
