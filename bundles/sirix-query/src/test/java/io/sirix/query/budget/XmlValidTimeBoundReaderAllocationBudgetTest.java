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
  private static final int RUNS = 5;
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
        final long none = bytesPerRecord(chain, context, "plain", bound, 0);
        final long earlier = bytesPerRecord(chain, context, "earlier", bound, 0);
        assertTrue(earlier <= none, "sdb:" + bound + " on a path of an earlier version: " + earlier
            + " bytes per record, without a configuration " + none);
      }
    }
  }

  @Test
  void aLongPathCostsWhatAShortOneCosts() {
    try (final BasicXmlDBStore store = store();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      for (final String bound : new String[] {"valid-from", "valid-to"}) {
        final long shortPath = bytesPerRecord(chain, context, "short", bound, RECORDS);
        final long longPath = bytesPerRecord(chain, context, "long", bound, RECORDS);
        assertTrue(longPath <= shortPath,
            "sdb:" + bound + " with a long path: " + longPath + " bytes per record, with a short one " + shortPath);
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

  /** The least of a few runs: the first ones also pay for class loading and page reads. */
  private static long bytesPerRecord(final SirixCompileChain chain, final SirixQueryContext context,
      final String resource, final String bound, final long answers) {
    final String query = "count(for $r in xn:doc('db','" + resource + "')/r/p return sdb:" + bound + "($r))";
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    for (int run = 0; run < RUNS; run++) {
      final Query compiled = new Query(chain, query);
      final long before = threads.getCurrentThreadAllocatedBytes();
      final long bounds = ((IntNumeric) compiled.evaluate(context)).longValue();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      assertEquals(answers, bounds, query);
    }
    return least / RECORDS;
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
