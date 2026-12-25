package io.sirix.query.function.jn.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.ValidTimeSplitRunner;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.function.jn.diff.Diff;
import io.sirix.query.json.JsonDBItem;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplitException;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

/**
 * Changes or ends the validity of records for a part of their valid time (VTP-601):
 *
 * <ul>
 * <li>{@code jn:update-valid-time-portion($records, $from as xs:string?, $to as xs:string?, $patch) as
 * object()}</li>
 * <li>{@code jn:delete-valid-time-portion($records, $from as xs:string?, $to as xs:string?) as
 * object()}</li>
 * </ul>
 *
 * <p>
 * The call returns which record became which pieces. It writes at once, like {@code sdb:commit},
 * because an updating expression could not return anything.
 */
public final class SplitValidTimePortion extends AbstractFunction {

  public static final QNm UPDATE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "update-valid-time-portion");

  public static final QNm DELETE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "delete-valid-time-portion");

  private static final SequenceType RECORDS = new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrMany);
  private static final SequenceType BOUND = new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne);
  private static final SequenceType MAPPING = new SequenceType(AnyItemType.ANY, Cardinality.One);

  private final boolean update;

  private SplitValidTimePortion(final QNm name, final boolean update, final Signature signature) {
    super(name, signature, true);
    this.update = update;
  }

  public static SplitValidTimePortion update() {
    return new SplitValidTimePortion(UPDATE, true, new Signature(MAPPING, RECORDS, BOUND, BOUND, RECORDS));
  }

  public static SplitValidTimePortion delete() {
    return new SplitValidTimePortion(DELETE, false, new Signature(MAPPING, RECORDS, BOUND, BOUND));
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final Selection selection = new Selection(ctx, args[0]);
    try {
      final ValidTimeRange portion = ValidTimeRange.parse(bound(args[1]), bound(args[2]));
      final ValidTimeSplitPatch patch = update
          ? ValidTimeSplitPatch.forJson(json(args[3]))
          : null;
      final JsonDBItem first = selection.first;
      return Diff.parseJsonToBrackitItem(first == null
          ? nothingSelected()
          : ValidTimeSplitRunner.run(ctx, first, selection.nodeKeys.toLongArray(), selection.revisions.toIntArray(),
              portion, patch).toJson());
    } catch (final ValidTimeSplitException refusal) {
      throw ValidTimeSplitRunner.asQueryException(refusal);
    }
  }

  private String nothingSelected() {
    return "{\"operation\":\"" + (update
        ? "update"
        : "delete") + "\",\"baseRevision\":null,\"revision\":null,\"committed\":false,"
        + "\"selected\":0,\"affected\":0,\"created\":0,\"deleted\":0,\"records\":[]}";
  }

  private static @Nullable String bound(final @Nullable Sequence argument) {
    return argument == null
        ? null
        : ((Str) argument).stringValue();
  }

  private static String json(final @Nullable Sequence patch) {
    final StringWriter text = new StringWriter();
    try (PrintWriter out = new PrintWriter(text)) {
      if (patch != null) {
        new StringSerializer(out).serialize(patch);
      }
    }
    return text.toString();
  }

  /** The selected records. All of them are read before the first one is changed. */
  private static final class Selection {

    private final LongArrayList nodeKeys = new LongArrayList();
    private final IntArrayList revisions = new IntArrayList();
    private @Nullable JsonDBItem first;
    private @Nullable Path resource;

    private Selection(final QueryContext ctx, final @Nullable Sequence records) {
      if (records == null) {
        return;
      }
      if (records instanceof final Item item) {
        // One item, also if it is an array: iterating that would read its members instead.
        add(ctx, item);
        return;
      }
      try (Iter items = records.iterate()) {
        for (Item item = items.next(); item != null; item = items.next()) {
          add(ctx, item);
        }
      }
    }

    private void add(final QueryContext ctx, final Item item) {
      if (!(item instanceof final JsonDBItem record)) {
        throw new QueryException(JNFun.ERR_NOT_A_STORED_ITEM,
            "A valid-time split needs records that were read from a resource, not %s", item.itemType());
      }
      final Path itemResource = record.getResourceSession().getResourceConfig().getResource();
      if (first == null) {
        MutationAuthorization.requireWritable(ctx, record);
        first = record;
        resource = itemResource;
      } else if (!itemResource.equals(resource)) {
        throw new QueryException(JNFun.ERR_INVALID_ARGUMENT,
            "The records of a valid-time split must be of one resource, but there are some of '%s' and '%s'", resource,
            itemResource);
      }
      nodeKeys.add(record.getNodeKey());
      revisions.add(record.getTrx().getRevisionNumber());
    }
  }
}
