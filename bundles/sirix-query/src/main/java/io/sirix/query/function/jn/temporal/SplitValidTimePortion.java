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
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.ValidTimeSplitRunner;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.function.jn.diff.Diff;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.XmlDBNode;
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
 * <li>{@code xn:update-valid-time-portion} and {@code xn:delete-valid-time-portion}, the same for
 * XML elements</li>
 * </ul>
 *
 * <p>
 * The call returns which record became which pieces. It writes at once, like {@code sdb:commit},
 * because an updating expression could not return anything.
 */
public final class SplitValidTimePortion extends AbstractFunction {

  public static final QNm UPDATE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "update-valid-time-portion");

  public static final QNm DELETE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "delete-valid-time-portion");

  /** {@link #UPDATE} for XML elements. */
  public static final QNm UPDATE_XML = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "update-valid-time-portion");

  /** {@link #DELETE} for XML elements. */
  public static final QNm DELETE_XML = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "delete-valid-time-portion");

  /**
   * @param name {@link #UPDATE} or {@link #UPDATE_XML}, whose last parameter is the patch, or
   *        {@link #DELETE} or {@link #DELETE_XML}
   */
  public SplitValidTimePortion(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  /** Whether a function of this name splits. */
  public static boolean isSplit(final Object name) {
    return UPDATE.equals(name) || DELETE.equals(name) || UPDATE_XML.equals(name) || DELETE_XML.equals(name);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final QNm name = getName();
    final boolean update = name.equals(UPDATE) || name.equals(UPDATE_XML);
    final boolean xml = name.equals(UPDATE_XML) || name.equals(DELETE_XML);
    final Selection selection = new Selection(ctx, args[0], xml);
    try {
      final ValidTimeRange portion = ValidTimeRange.parse(bound(args[1]), bound(args[2]));
      final ValidTimeSplitPatch patch = update
          ? patch(json(args[3]), xml)
          : null;
      final long[] nodeKeys = selection.nodeKeys.toLongArray();
      final int[] revisions = selection.revisions.toIntArray();
      return Diff.parseJsonToBrackitItem(switch (selection.first) {
        case null -> nothingSelected(update);
        case final XmlDBNode first ->
          ValidTimeSplitRunner.run(ctx, first, nodeKeys, revisions, portion, patch).toJson();
        case final Item first ->
          ValidTimeSplitRunner.run(ctx, (JsonDBItem) first, nodeKeys, revisions, portion, patch).toJson();
      });
    } catch (final ValidTimeSplitException refusal) {
      throw ValidTimeSplitRunner.asQueryException(refusal);
    }
  }

  private static ValidTimeSplitPatch patch(final String json, final boolean xml) {
    return xml
        ? ValidTimeSplitPatch.forXml(json)
        : ValidTimeSplitPatch.forJson(json);
  }

  private static String nothingSelected(final boolean update) {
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
    private final boolean xml;
    private @Nullable Item first;
    private @Nullable Path resource;

    private Selection(final QueryContext ctx, final @Nullable Sequence records, final boolean xml) {
      this.xml = xml;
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
      final NodeReadOnlyTrx rtx;
      final long nodeKey;
      if (xml && item instanceof final XmlDBNode node) {
        rtx = node.getTrx();
        nodeKey = node.getNodeKey();
      } else if (!xml && item instanceof final JsonDBItem json) {
        rtx = json.getTrx();
        nodeKey = json.getNodeKey();
      } else {
        throw new QueryException(xml
            ? XMLFun.ERR_NOT_A_STORED_ITEM
            : JNFun.ERR_NOT_A_STORED_ITEM, "A valid-time split needs records that were read from %s resource, not %s",
            xml
                ? "an XML"
                : "a JSON",
            item.itemType());
      }
      final Path itemResource = rtx.getResourceSession().getResourceConfig().getResource();
      if (first == null) {
        MutationAuthorization.requireWritable(ctx, item);
        first = item;
        resource = itemResource;
      } else if (!itemResource.equals(resource)) {
        throw new QueryException(xml
            ? XMLFun.ERR_NOT_A_STORED_ITEM
            : JNFun.ERR_INVALID_ARGUMENT,
            "The records of a valid-time split must be of one resource, but there are some of '%s' and '%s'", resource,
            itemResource);
      }
      nodeKeys.add(nodeKey);
      revisions.add(rtx.getRevisionNumber());
    }
  }
}
