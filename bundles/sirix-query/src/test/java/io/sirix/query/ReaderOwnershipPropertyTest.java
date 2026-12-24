package io.sirix.query;

import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-804 over any order of calls on one session: the readers open afterwards are the ones open
 * before plus one for each document handed out, and a second thread's readers stay the same. An
 * order matters because closing a document used to close what other calls and threads still read.
 */
final class ReaderOwnershipPropertyTest {

  /** One call on resource {@code plain}, which has no valid time, and what it hands out. */
  enum Call {
    REFUSED_VALID_AT("jn:valid-at('t','plain',VALID)", true, 0), REFUSED_BITEMPORAL(
        "jn:open-bitemporal('t','plain',TX,VALID)", true, 0), REFUSED_GROUPING(
            "for $c in jn:open-bitemporal('t','plain',TX,VALID) let $g := $c.g group by $g order by $g"
                + " return {\"g\":$g,\"n\":count($c)}",
            true, 0), REFUSED_DIFF("jn:diff('t','plain',1,7)", true, 0), DELETED(
                "sdb:is-deleted(jn:doc('t','plain')[0])", false, 1), DOCUMENT("jn:size(jn:doc('t','plain'))", false,
                    1), HISTORY("count(sdb:item-history(jn:doc('t','plain')[0]))", false, 2);

    private final String query;
    private final boolean refused;
    private final int handedOut;

    Call(final String query, final boolean refused, final int handedOut) {
      this.query = query.replace("TX", TemporalReaderFixture.TX).replace("VALID", TemporalReaderFixture.VALID);
      this.refused = refused;
      this.handedOut = handedOut;
    }
  }

  private static Path directory;

  @BeforeContainer
  static void createDatabase() throws Exception {
    directory = Files.createTempDirectory("sirix-reader-ownership-");
    TemporalReaderFixture.create(directory);
  }

  @AfterContainer
  static void dropDatabase() throws IOException {
    try (Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  @Property(tries = 60)
  @Verifies("QRY-804")
  void anyOrderOfCallsLeavesOnlyTheReadersItHandedOut(@ForAll @Size(min = 1, max = 8) final List<Call> calls)
      throws Exception {
    try (final BasicJsonDBStore store = TemporalReaderFixture.store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var readers = new OpenReaders(store.lookup("t").getDatabase().beginResourceSession("plain"), 1)) {
      int handedOut = 0;
      for (final Call call : calls) {
        boolean failed = false;
        try {
          TemporalReaderFixture.run(chain, context, call.query);
        } catch (final RuntimeException refusal) {
          failed = true;
        }
        assertTrue(failed == call.refused, () -> call + " is refused: " + call.refused);
        handedOut += call.handedOut;
        readers.assertOnlyHandedOut(handedOut, call.toString());
      }
    }
  }
}
