package io.sirix.query;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.QueryExecution;
import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitError;
import io.sirix.service.validtime.ValidTimeSplitException;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.service.validtime.ValidTimeSplitResult;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * Runs the one valid-time split that a query may make in a resource (VTP-601): finds the writer,
 * checks that the records are still as the query read them, splits, and commits if the query
 * context commits by itself. What a split does is decided by {@link ValidTimeSplit} alone.
 */
public final class ValidTimeSplitRunner {

  /** The splits of the running query. One runner belongs to one {@link SirixQueryContext}. */
  private final Map<Path, ValidTimeSplitResult> splits = new HashMap<>();

  private @Nullable QueryExecution execution;

  ValidTimeSplitRunner() {}

  /**
   * Splits JSON records that a query has read.
   *
   * @param context the context of the query
   * @param first one of the records; all are of its resource
   * @param nodeKeys the node keys of the records
   * @param revisions the revision each of them was read in
   * @param patch the change, or {@code null} for a delete
   * @return the mapping; it says whether the split is committed
   * @throws QueryException if the split is refused; its code is the one of
   *         {@link ValidTimeSplitError}
   */
  public static ValidTimeSplitResult run(final QueryContext context, final JsonDBItem first, final long[] nodeKeys,
      final int[] revisions, final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    Objects.requireNonNull(first, "first");
    final JsonResourceSession session = first.getResourceSession();
    return run(context, session, nodeKeys, revisions, portion, writer -> patch == null
        ? ValidTimeSplit.delete(writer, nodeKeys, 0, nodeKeys.length, portion)
        : ValidTimeSplit.update(writer, nodeKeys, 0, nodeKeys.length, portion, patch),
        () -> closeWithStore(first, session));
  }

  /**
   * Splits XML records that a query has read, as
   * {@link #run(QueryContext, JsonDBItem, long[], int[], ValidTimeRange, ValidTimeSplitPatch)} does
   * JSON records.
   */
  public static ValidTimeSplitResult run(final QueryContext context, final XmlDBNode first, final long[] nodeKeys,
      final int[] revisions, final ValidTimeRange portion, final @Nullable ValidTimeSplitPatch patch) {
    Objects.requireNonNull(first, "first");
    return run(context, first.getTrx().getResourceSession(), nodeKeys, revisions, portion, writer -> patch == null
        ? ValidTimeSplit.delete(writer, nodeKeys, 0, nodeKeys.length, portion)
        : ValidTimeSplit.update(writer, nodeKeys, 0, nodeKeys.length, portion, patch),
        // The XML store closes the writers of its databases without being told of them.
        () -> {
        });
  }

  private static <W extends NodeTrx & NodeCursor> ValidTimeSplitResult run(final QueryContext context,
      final ResourceSession<?, W> session, final long[] nodeKeys, final int[] revisions, final ValidTimeRange portion,
      final Function<W, ValidTimeSplitResult> split, final Runnable keepWriter) {
    Objects.requireNonNull(portion, "portion");
    Objects.checkFromIndexSize(0, nodeKeys.length, revisions.length);
    if (!(context instanceof final SirixQueryContext sirixContext)) {
      throw new IllegalArgumentException("A valid-time split needs a SirixQueryContext: " + context);
    }
    final ValidTimeSplitRunner runner = sirixContext.validTimeSplits();
    // The threads of a parallel query share the writer of a resource, so that only one may look for it.
    synchronized (runner) {
      return runner.run(sirixContext, session, nodeKeys, revisions, split, keepWriter);
    }
  }

  /** The form in which a query raises {@code refusal}. */
  public static QueryException asQueryException(final ValidTimeSplitException refusal) {
    return new QueryException(refusal, code(refusal.getCode()), (Object) refusal.getMessage());
  }

  /** {@code VTP0008}: the split cannot have a revision of its own. */
  public static QueryException refused(final String reason) {
    final ValidTimeSplitError error = ValidTimeSplitError.VTP0008;
    return new QueryException(code(error), (Object) (error + ": " + reason));
  }

  private static QNm code(final ValidTimeSplitError error) {
    return new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, error.name());
  }

  private <W extends NodeTrx & NodeCursor> ValidTimeSplitResult run(final SirixQueryContext context,
      final ResourceSession<?, W> session, final long[] nodeKeys, final int[] revisions,
      final Function<W, ValidTimeSplitResult> split, final Runnable keepWriter) {
    final Path resource = session.getResourceConfig().getResource();
    refuseSecondSplit(resource);

    final Optional<W> open = session.getNodeTrx();
    final W writer = open.orElseGet(session::beginNodeTrx);
    ValidTimeSplitResult result;
    try {
      refusePendingChanges(writer);
      final long incarnation = session.getResourceConfig().getIncarnationId();
      for (int index = 0; index < nodeKeys.length; index++) {
        writer.checkPrecondition(WritePrecondition.subtreeUnchanged(incarnation, revisions[index], nodeKeys[index]));
      }
      result = split.apply(writer);
      if (!result.getRecords().isEmpty() && context.commitStrategy() == CommitStrategy.AUTO) {
        writer.commit(context.getCommitMessage(), context.commitTimestamp());
        result = result.asCommitted();
        SirixQueryContext.invalidateStatisticsForResource(writer);
      }
    } catch (final RuntimeException | Error failure) {
      // Nobody else knows a writer that was opened here. One that was open keeps its state: it refuses
      // to commit if the split had begun.
      if (open.isEmpty()) {
        SirixQueryContext.release(writer, failure);
      }
      throw failure;
    }
    splits.put(resource, result);
    if (open.isEmpty()) {
      if (!result.getRecords().isEmpty() && !result.isCommitted()) {
        keepWriter.run();
      } else {
        writer.close();
      }
    }
    return result;
  }

  private void refuseSecondSplit(final Path resource) {
    final QueryExecution current = QueryExecution.current();
    if (execution != current) {
      execution = current;
      splits.clear();
    }
    final ValidTimeSplitResult earlier = splits.get(resource);
    if (earlier != null) {
      final String outcome;
      if (earlier.isCommitted()) {
        outcome = "committed revision " + earlier.getRevision();
      } else if (!earlier.getRecords().isEmpty()) {
        outcome = "is waiting for its commit as revision " + earlier.getRevision();
      } else {
        outcome = "affected no record of revision " + earlier.getRevision();
      }
      throw refused(
          "a split of this resource in the same query " + outcome + "; name all records in one call instead of a loop");
    }
  }

  /** The service refuses them too, but this comes before the precondition in the order of VTP-603. */
  private static void refusePendingChanges(final NodeTrx writer) {
    if (writer instanceof final InternalNodeTrx<?> internal && internal.hasPendingChanges()) {
      throw refused("the writer has changes that are not committed; a split needs a revision of its own");
    }
  }

  private static void closeWithStore(final JsonDBItem first, final JsonResourceSession session) {
    final JsonDBStore store = first.getCollection().getJsonDBStore();
    if (store != null) {
      store.registerWriteSession(session);
    }
  }
}
