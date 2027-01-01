package io.sirix.query.function.sdb.trx;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.StaticContext;
import io.brackit.query.sequence.ItemSequence;
import io.sirix.axis.temporal.HistoryWalk;
import io.sirix.query.FailedLookupCleanup;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.access.ReadTransactionScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.node.XmlDBNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * <p>
 * Function for getting the item in all revisions in which it has been changed (order ascending).
 * Supported signature is:
 * </p>
 * <ul>
 * <li><code>sdb:item-history($item as xs:structured-item) as xs:structured-item+</code></li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class ItemHistory extends AbstractFunction {

  /**
   * Get function name.
   */
  public final static QNm NODE_HISTORY = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "item-history");

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public ItemHistory(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final StructuredDBItem<?> item = ((StructuredDBItem<?>) args[0]);
    final NodeReadOnlyTrx rtx = item.getTrx();

    final var resourceSession = rtx.getResourceSession();
    // QRY-801: the store's implicit revision is the most recent one this query sees; the record's
    // revision list read there holds no later revision.
    final int mostRecent = ImplicitRevisionResolver.forItem(ctx, item);
    if (mostRecent == 0) {
      return null;
    }
    final HistoryWalk walk = new HistoryWalk(rtx, mostRecent);
    final NodeReadOnlyTrx rtxInMostRecentRevision = resourceSession.beginNodeReadOnlyTrx(mostRecent);

    // RecordRevisionsLookup owns the storeNodeHistory/stale-record guards for the
    // RECORD_TO_REVISIONS index — null means "no usable index entry", fall back to the scan.
    final int[] indexedRevisions;
    try {
      indexedRevisions = RecordRevisionsLookup.revisionsFor(rtxInMostRecentRevision, item.getNodeKey());
    } finally {
      rtxInMostRecentRevision.close();
    }

    if (indexedRevisions == null) {
      final Deque<Item> sequences = new ArrayDeque<>();
      final RecordStampHistory history = new RecordStampHistory(resourceSession, item.getNodeKey());
      final Queue<NodeReadOnlyTrx> opened = new ArrayDeque<>();
      try {
        int revision = mostRecent;
        while (revision > 0) {
          final NodeReadOnlyTrx rtxInRevision = walk.reached(resourceSession.beginNodeReadOnlyTrx(revision));
          opened.add(rtxInRevision);
          if (rtxInRevision.moveTo(item.getNodeKey())) {
            if (rtxInRevision instanceof XmlNodeReadOnlyTrx) {
              assert item instanceof XmlDBNode;
              final var xmlDBNode =
                  new XmlDBNode((XmlNodeReadOnlyTrx) rtxInRevision, ((XmlDBNode) item).getCollection());
              sequences.addFirst(xmlDBNode);
            } else if (rtxInRevision instanceof JsonNodeReadOnlyTrx trx) {
              assert item instanceof JsonDBItem;
              final var jsonItem = new JsonItemFactory().getSequence(trx, ((JsonDBItem) item).getCollection());
              sequences.addFirst(jsonItem);
            }
            revision = history.olderThan(rtxInRevision);
          } else {
            final boolean mayBeOlder = !RecordStampHistory.notYetAllocated(rtxInRevision, item.getNodeKey());
            rtxInRevision.close();
            revision = mayBeOlder
                ? revision - 1
                : RecordStampHistory.NONE;
          }
        }
      } catch (final RuntimeException | Error failure) {
        closeOpened(failure, opened);
        throw failure;
      }

      return new ItemSequence(sequences.toArray(new Item[0]));
    } else {
      // Fast path: use RECORD_TO_REVISIONS index for the revision list,
      // then open all transactions concurrently using virtual threads.
      final int[] revisions = indexedRevisions;
      final long nodeKey = item.getNodeKey();
      final boolean isJson = item instanceof JsonDBItem;
      final JsonItemFactory jsonItemFactory = isJson
          ? new JsonItemFactory()
          : null;

      // Open transactions and resolve nodes in parallel using virtual threads
      final Item[] results = new Item[revisions.length];
      final ResourceConfiguration configuration = resourceSession.getResourceConfig();
      final Queue<NodeReadOnlyTrx> opened = new ConcurrentLinkedQueue<>();
      try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
        final List<Future<?>> futures = new ArrayList<>(revisions.length);
        for (int i = 0; i < revisions.length; i++) {
          final int idx = i;
          final int revision = revisions[i];
          futures.add(executor.submit(ReadTransactionScope.carry("history read", revision, configuration, () -> {
            final NodeReadOnlyTrx rtxInRevision = walk.reached(resourceSession.beginNodeReadOnlyTrx(revision));
            opened.add(rtxInRevision);
            if (rtxInRevision.moveTo(nodeKey)) {
              if (isJson) {
                results[idx] = jsonItemFactory.getSequence((JsonNodeReadOnlyTrx) rtxInRevision,
                    ((JsonDBItem) item).getCollection());
              } else {
                results[idx] = new XmlDBNode((XmlNodeReadOnlyTrx) rtxInRevision, ((XmlDBNode) item).getCollection());
              }
            } else {
              rtxInRevision.close();
            }
          })));
        }
        for (final Future<?> future : futures) {
          future.get();
        }
      } catch (final Exception | Error e) {
        // The executor is closed by now, so no task opens a reader after this.
        closeOpened(e, opened);
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        if (e instanceof Error error) {
          throw error;
        }
        throw new RuntimeException("Failed to load item history in parallel", e);
      }

      // Filter out nulls (revisions where node wasn't found) and collect in order
      final List<Item> sequences = new ArrayList<>(revisions.length);
      for (final Item result : results) {
        if (result != null) {
          sequences.add(result);
        }
      }

      return new ItemSequence(sequences.toArray(new Item[0]));
    }
  }

  /** QRY-804: a history that fails hands out no item, so it closes every reader it opened. */
  private static void closeOpened(final Throwable failure, final Queue<NodeReadOnlyTrx> opened) {
    for (final NodeReadOnlyTrx reader : opened) {
      FailedLookupCleanup.closeAfter(failure, reader::close);
    }
  }
}
