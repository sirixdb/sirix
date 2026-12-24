package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.StaticContext;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.function.jn.temporal.OpenBitemporal;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-804 for the functions of a query: what a call opens and does not hand out is closed when it
 * returns or refuses, and nothing else is - not the session, not an earlier document, not a second
 * thread's readers.
 */
final class ReaderOwnershipTest {

  /** More than one call, so a leak shows as growth and not as a constant offset. */
  private static final int CALLS = 3;

  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"jn:valid-at('t','plain',VALID)", "jn:open-bitemporal('t','plain',TX,VALID)",
      "jn:valid-at('t','plain',VALID).id", "count(jn:open-bitemporal('t','plain',TX,VALID))"})
  @Verifies("QRY-804")
  void aRefusedOpenerClosesTheDocumentItOpened(final String call) throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("plain"), 1)) {
      for (int i = 0; i < CALLS; i++) {
        final RuntimeException refusal =
            assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context, query(call)));
        assertTrue(refusal.toString().contains("valid time configuration"), refusal::toString);
      }
      readers.assertUnchanged(call);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:valid-at('t','rows',VALID)", "jn:open-bitemporal('t','rows',TX,VALID)"})
  @Verifies("QRY-804")
  void anAnsweringOpenerHandsOutOneReaderThatStaysReadable(final String call) throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("rows"), 1)) {
      final Sequence first = new Query(chain, query(call)).execute(context);
      readers.assertOnlyHandedOut(1, call);
      for (int i = 1; i < CALLS; i++) {
        TemporalReaderFixture.run(chain, context, query(call));
      }
      readers.assertOnlyHandedOut(CALLS, call);
      context.bind(new QNm("first"), first);
      assertEquals("9", TemporalReaderFixture.run(chain, context,
          "declare variable $first external; sum(for $r in $first return $r.v)"));
    }
  }

  /** The optimizer's slice form fails after the document is open; it hands nothing out either. */
  @Test
  @Verifies("QRY-804")
  void aFailingSliceClosesTheDocumentItOpened() throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("rows"), 1)) {
      final DateTime transactionTime = new DateTime("2024-02-01T00:00:00Z");
      final DateTime validTime = new DateTime("2024-03-01T00:00:00Z");
      final Sequence[] arguments =
          {new Str("t"), new Str("rows"), transactionTime, validTime, new Str("vf"), new Int32(99), validTime};
      for (int i = 0; i < CALLS; i++) {
        assertThrows(RuntimeException.class,
            () -> OpenBitemporal.forSlice().execute((StaticContext) null, context, arguments));
      }
      readers.assertUnchanged("a slice with an unknown comparison mode");
    }
  }

  @Test
  @Verifies("QRY-804")
  void anXmlItemHistoryHandsOutOneReaderForEachRevisionOfTheNode() throws Exception {
    try (final var store = BasicXmlDBStore.newBuilder().location(directory).storeNodeHistory(false).build();
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      TemporalReaderFixture.run(chain, context, "xn:store('x','r',<a><b/></a>)");
      TemporalReaderFixture.run(chain, context, "insert nodes <c/> into xn:doc('x','r')/a");
      final String history = "for $a in sdb:item-history(xn:doc('x','r')/a) return count($a/*)";
      assertEquals("1 2", TemporalReaderFixture.run(chain, context, history));
      try (final var readers = new OpenReaders(store.lookup("x").getDatabase().beginResourceSession("r"), 2)) {
        for (int i = 0; i < CALLS; i++) {
          assertEquals("1 2", TemporalReaderFixture.run(chain, context, history));
        }
        // The document, and the node in each of its two revisions.
        readers.assertOnlyHandedOut(3 * CALLS, history);
      }
    }
  }

  /**
   * A document's cursor is a proxy when a lookup made it and may be a plain transaction otherwise.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-804")
  void releasingADocumentClosesItsReaderAndNoOther(final boolean proxied) throws Exception {
    TemporalReaderFixture.create(directory);
    try (final var store = TemporalReaderFixture.store(directory)) {
      final var session = store.lookup("t").getDatabase().beginResourceSession("rows");
      try (final var readers = new OpenReaders(session, 1)) {
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1);
        ThreadSafeJsonReadOnlyTrx.releaseOwner(proxied
            ? new ThreadSafeJsonReadOnlyTrx(reader)
            : reader);
        assertTrue(reader.isClosed());
        readers.assertUnchanged("releaseOwner");
      }
    }
  }

  private static String query(final String call) {
    return call.replace("TX", TemporalReaderFixture.TX).replace("VALID", TemporalReaderFixture.VALID);
  }
}
