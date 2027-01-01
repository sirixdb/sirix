package io.sirix.query.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.brackit.query.atomic.IntNumeric;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code sdb:valid-from} and {@code sdb:valid-to} run once per row, so the configured paths of the
 * resource are parsed when its configuration is built and never when a row is read (QRY-910).
 *
 * <p>
 * Two budgets hold that, each against a resource of this test that answers the same rows through
 * the same reader:
 * </p>
 * <ul>
 * <li>a resource whose paths CONF-112 does not allow answers the empty sequence, and costs per row
 * what a resource without any valid-time configuration costs, which answers the same empty
 * sequence: deciding that a path names no bound may neither parse nor raise;</li>
 * <li>a resource configured with long paths costs per row what the same records with short paths
 * cost: a path that was parsed once cannot make a row dearer.</li>
 * </ul>
 *
 * <p>
 * The resources store no DeweyIDs, which would copy the ID of every node a cursor reaches; that
 * copy belongs to the cursor and would hide what the reader adds.
 * </p>
 */
@Verifies("QRY-910")
final class XmlValidTimeBoundReaderAllocationBudgetTest {
  private static final int RECORDS = 2_000;
  /** So many runs of each resource in a row must cost the same before they are compared. */
  private static final int SETTLED_RUNS = 3;
  private static final int SETTLED_BYTES = RECORDS / 4;
  private static final int MOST_RUNS = 200;
  private static final String FROM = "2027-01-01T00:00:00Z";
  private static final String TO = "2028-01-01T00:00:00Z";
  /** Long enough that parsing it once per row would show, and still one NCName. */
  private static final String LONG_FROM =
      "validFromOfTheRecordUnderAnUnusuallyLongAttributeNameTheConfigurationRepeats";
  private static final String LONG_TO = "validToOfTheRecordUnderAnUnusuallyLongAttributeNameTheConfigurationRepeatsXyz";

  @TempDir
  Path directory;

  @BeforeEach
  void storeTheResources() throws IOException {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      // The same records four times; only the configured paths differ.
      store(chain, context, "plain", document("validFrom", "validTo"), "");
      store(chain, context, "earlier", document("validFrom", "validTo"),
          ",{'validFromPath':'@validFrom','validToPath':'@validTo'}");
      store(chain, context, "short", document("f", "t"), ",{'validFromPath':'@f','validToPath':'@t'}");
      store(chain, context, "long", document(LONG_FROM, LONG_TO),
          ",{'validFromPath':'@" + LONG_FROM + "','validToPath':'@" + LONG_TO + "'}");
    }
    writePathsOfAnEarlierVersion();
  }

  @Test
  void aPathThatNamesNoBoundCostsWhatNoConfigurationCosts() {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      for (final String bound : new String[] {"valid-from", "valid-to"}) {
        assertNothingAddedPerRecord(chain, context, bound, "plain", "earlier", 0);
      }
    }
  }

  @Test
  void aLongPathCostsWhatAShortOneCosts() {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      for (final String bound : new String[] {"valid-from", "valid-to"}) {
        assertNothingAddedPerRecord(chain, context, bound, "short", "long", RECORDS);
      }
    }
  }

  /**
   * A resource created before CONF-112 can hold a path that names no bound of an XML record. Such a
   * resource cannot be created any more, so its settings are rewritten as that version wrote them.
   */
  private void writePathsOfAnEarlierVersion() throws IOException {
    final Path settings = directory.resolve("db")
                                   .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                   .resolve("earlier")
                                   .resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
    final String earlier = StoreTextFiles.readSettings(settings)
                                         .replace("\"@validFrom\"", "\"$.validFrom\"")
                                         .replace("\"@validTo\"", "\"$.validTo\"");
    assertTrue(earlier.contains("\"$.validFrom\"") && earlier.contains("\"$.validTo\""), earlier);
    StoreTextFiles.writeSettings(settings, earlier);
  }

  /**
   * Reading {@code resource} must allocate less than one extra byte per record over
   * {@code reference}, compared over whole runs. Equal rounded averages already allow a difference of
   * up to RECORDS - 1 bytes, so the largest accepted difference does not grow; only the accident of
   * where the rounding boundary lies is gone.
   *
   * <p>
   * What a run allocates changes in steps of 24 bytes per record and more while the JVM compiles,
   * down and up again. The runs of both resources alternate, and they are compared once neither has
   * changed over a few of them: then no step lies between the readings. Proven with a 16-byte object
   * for every 8th record, which fails for each path; one for every 16th record lies exactly on the
   * limit.
   */
  private static void assertNothingAddedPerRecord(final SirixCompileChain chain, final SirixQueryContext context,
      final String bound, final String reference, final String resource, final long answers) {
    final long[] expected = new long[SETTLED_RUNS];
    final long[] actual = new long[SETTLED_RUNS];
    int runs = 0;
    while (runs < SETTLED_RUNS || !isSettled(expected) || !isSettled(actual)) {
      assertTrue(runs < MOST_RUNS, "the allocation never settled: " + Arrays.toString(expected) + " bytes in '"
          + reference + "', " + Arrays.toString(actual) + " bytes in '" + resource + "'");
      expected[runs % SETTLED_RUNS] = allocatedBytes(chain, context, reference, bound, answers);
      actual[runs % SETTLED_RUNS] = allocatedBytes(chain, context, resource, bound, answers);
      runs++;
    }
    final long difference = least(actual) - least(expected);
    assertTrue(difference < RECORDS,
        "sdb:" + bound + " of " + RECORDS + " records in '" + resource + "': " + Arrays.toString(actual)
            + " bytes, in '" + reference + "': " + Arrays.toString(expected) + " bytes, difference: " + difference
            + " bytes, limit (exclusive): " + RECORDS + " bytes, after " + runs + " runs");
  }

  private static boolean isSettled(final long[] readings) {
    return Arrays.stream(readings).max().orElseThrow() - least(readings) < SETTLED_BYTES;
  }

  private static long least(final long[] readings) {
    return Arrays.stream(readings).min().orElseThrow();
  }

  private static long allocatedBytes(final SirixCompileChain chain, final SirixQueryContext context,
      final String resource, final String bound, final long answers) {
    final String query = "count(for $r in xn:doc('db','" + resource + "')/r/p return sdb:" + bound + "($r))";
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final Query compiled = new Query(chain, query);
    final long before = threads.getCurrentThreadAllocatedBytes();
    final long bounds = ((IntNumeric) compiled.evaluate(context)).longValue();
    final long allocated = threads.getCurrentThreadAllocatedBytes() - before;
    assertEquals(answers, bounds, query);
    return allocated;
  }

  private static String document(final String from, final String to) {
    final StringBuilder records = new StringBuilder("<r>");
    for (int record = 0; record < RECORDS; record++) {
      records.append("<p ")
             .append(from)
             .append("='")
             .append(FROM)
             .append("' ")
             .append(to)
             .append("='")
             .append(TO)
             .append("'/>");
    }
    return records.append("</r>").toString();
  }

  private static void store(final SirixCompileChain chain, final SirixQueryContext context, final String resource,
      final String document, final String options) {
    new Query(chain, "xn:store('db','" + resource + "'," + document + options + ")").evaluate(context);
  }

  private BasicXmlDBStore store() {
    return BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(false).build();
  }
}
