package io.sirix.query.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.brackit.query.atomic.IntNumeric;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The exact valid-time scan of an XML resource (VER-402) allocates no more per record than the scan
 * of a JSON resource with the same records. Both run as {@code valid-at} without an index and match
 * nothing, so the figure is the cost of looking at a record.
 *
 * <p>
 * Neither resource stores DeweyIDs, which is the default for JSON but not for XML. With them, every
 * cursor move copies the ID of the node it reaches, in any XML read; that copy belongs to the
 * cursor and would hide what the scan adds.
 * </p>
 */
@Verifies("VER-402")
final class XmlValidTimeScanAllocationBudgetTest {
  private static final int RECORDS = 4_000;
  private static final int RUNS = 5;
  private static final String FROM = "2027-01-01T00:00:00Z";
  private static final String TO = "2028-01-01T00:00:00Z";
  private static final String BEFORE_ALL = "xs:dateTime('2026-01-01T00:00:00Z')";

  @TempDir
  Path directory;

  @Test
  void aRecordCostsNoMoreThanInJson() {
    final StringBuilder attributes = new StringBuilder("<r>");
    final StringBuilder children = new StringBuilder("<r>");
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      attributes.append("<p id='1' f='").append(FROM).append("' t='").append(TO).append("'/>");
      children.append("<p id='1'><f>").append(FROM).append("</f><t>").append(TO).append("</t></p>");
      json.append(i == 0
          ? ""
          : ",").append("{\"id\":\"1\",\"f\":\"").append(FROM).append("\",\"t\":\"").append(TO).append("\"}");
    }

    final long jsonBytes;
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','" + json.append(']')
          + "',{'validFromPath':'f','validToPath':'t','autoCreateValidTimeIndex':false()})").evaluate(context);
      jsonBytes = bytesPerRecord(chain, context, "count(jn:valid-at('db','r'," + BEFORE_ALL + "))");
    }
    try (
        final BasicXmlDBStore store =
            BasicXmlDBStore.newBuilder().location(directory.resolve("xml")).storeDeweyIds(false).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain,
          "xn:store('db','a'," + attributes.append("</r>") + ",{'validFromPath':'@f','validToPath':'@t'})").evaluate(
              context);
      new Query(chain,
          "xn:store('db','c'," + children.append("</r>") + ",{'validFromPath':'f','validToPath':'t'})").evaluate(
              context);
      for (final String resource : new String[] {"a", "c"}) {
        final long xmlBytes =
            bytesPerRecord(chain, context, "count(xn:valid-at('db','" + resource + "'," + BEFORE_ALL + "))");
        assertTrue(xmlBytes <= jsonBytes,
            "resource " + resource + ": " + xmlBytes + " bytes per record, JSON " + jsonBytes);
      }
    }
  }

  /** The least of a few runs: the first ones also pay for class loading and page reads. */
  private static long bytesPerRecord(final SirixCompileChain chain, final SirixQueryContext context,
      final String query) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    for (int run = 0; run < RUNS; run++) {
      final Query compiled = new Query(chain, query);
      final long before = threads.getCurrentThreadAllocatedBytes();
      final long matches = ((IntNumeric) compiled.evaluate(context)).longValue();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      assertEquals(0, matches);
    }
    return least / RECORDS;
  }
}
