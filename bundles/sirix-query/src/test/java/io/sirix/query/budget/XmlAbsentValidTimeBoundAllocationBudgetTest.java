package io.sirix.query.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.brackit.query.atomic.IntNumeric;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A bound a record does not carry is the ordinary open-ended record of VER-402, not an error: it is
 * unbounded in the scan and the empty sequence in {@code sdb:valid-from} and {@code sdb:valid-to}.
 * Answering it therefore costs no more per row than reading, parsing and answering a bound that is
 * there (QRY-910).
 *
 * <p>
 * A bound is absent when the configured attribute or child element is not on the record, and empty
 * when it is there and holds no text. The scan reads a bound only when it finds one, so only the
 * empty case reaches it; the bound readers answer the empty sequence in both cases.
 * </p>
 *
 * <p>
 * The resources store no DeweyIDs, which would copy the ID of every node a cursor reaches; that
 * copy belongs to the cursor and would hide what the bound costs.
 * </p>
 */
@Verifies("QRY-910")
@Verifies("VER-402")
final class XmlAbsentValidTimeBoundAllocationBudgetTest {
  private static final int RECORDS = 1_000;
  private static final int RUNS = 5;
  private static final String FROM = "2027-01-01T00:00:00Z";
  private static final String TO = "2028-01-01T00:00:00Z";
  /** Before every bound these records carry, so no record matches and no result is built. */
  private static final String BEFORE_ALL = "xs:dateTime('2026-01-01T00:00:00Z')";
  private static final String ATTRIBUTES = "'validFromPath':'@validFrom','validToPath':'@validTo'";
  private static final String CHILDREN = "'validFromPath':'validFrom','validToPath':'validTo'";

  @TempDir
  Path directory;

  @BeforeEach
  void storeTheResources() {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      store(chain, context, "attribute-present", "<p validFrom='" + FROM + "' validTo='" + TO + "'/>", ATTRIBUTES);
      store(chain, context, "attribute-absent", "<p/>", ATTRIBUTES);
      store(chain, context, "attribute-empty", "<p validFrom='' validTo=''/>", ATTRIBUTES);
      store(chain, context, "child-present", "<p><validFrom>" + FROM + "</validFrom><validTo>" + TO + "</validTo></p>",
          CHILDREN);
      store(chain, context, "child-absent", "<p/>", CHILDREN);
      store(chain, context, "child-empty", "<p><validFrom/><validTo/></p>", CHILDREN);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"attribute", "child"})
  void aBoundReaderCostsNoMoreForAnAbsentOrEmptyBound(final String shape) {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      for (final String bound : new String[] {"valid-from", "valid-to"}) {
        final long answered = bytesPerRecord(chain, context, reader(shape + "-present", bound), RECORDS);
        for (final String without : new String[] {"absent", "empty"}) {
          final long empty = bytesPerRecord(chain, context, reader(shape + "-" + without, bound), 0);
          assertTrue(empty <= answered, "sdb:" + bound + " on " + shape + " bounds that are " + without + ": " + empty
              + " bytes per record, for a bound that is answered " + answered);
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"attribute", "child"})
  void theScanCostsNoMoreForAnEmptyBound(final String shape) {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final long answered = bytesPerRecord(chain, context, scan(shape + "-present"), 0);
      final long empty = bytesPerRecord(chain, context, scan(shape + "-empty"), 0);
      assertTrue(empty <= answered, "xn:valid-at over " + shape + " bounds that are empty: " + empty
          + " bytes per record, over bounds that are read " + answered);
    }
  }

  private static String reader(final String resource, final String bound) {
    return "count(for $r in xn:doc('db','" + resource + "')/r/p return sdb:" + bound + "($r))";
  }

  private static String scan(final String resource) {
    return "count(xn:valid-at('db','" + resource + "'," + BEFORE_ALL + "))";
  }

  /** The least of a few runs: the first ones also pay for class loading and page reads. */
  private static long bytesPerRecord(final SirixCompileChain chain, final SirixQueryContext context, final String query,
      final long answers) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    for (int run = 0; run < RUNS; run++) {
      final Query compiled = new Query(chain, query);
      final long before = threads.getCurrentThreadAllocatedBytes();
      final long found = ((IntNumeric) compiled.evaluate(context)).longValue();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      assertEquals(answers, found, query);
    }
    return least / RECORDS;
  }

  private static void store(final SirixCompileChain chain, final SirixQueryContext context, final String resource,
      final String record, final String options) {
    final StringBuilder document = new StringBuilder("<r>");
    for (int written = 0; written < RECORDS; written++) {
      document.append(record);
    }
    new Query(chain, "xn:store('db','" + resource + "'," + document.append("</r>") + ",{" + options + "})").evaluate(
        context);
  }

  private BasicXmlDBStore store() {
    return BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(false).build();
  }
}
