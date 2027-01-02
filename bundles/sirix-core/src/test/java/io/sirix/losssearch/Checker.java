/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Int;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.expr.Cast;
import io.brackit.query.jdm.Type;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.Axis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.BatchDescendantAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.FollowingSiblingAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.JsonDescendantAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.PrecedingSiblingAxis;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.diff.JsonDiffSerializer;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.cas.CASFilterRange;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.PCRCollector;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionIndexFences;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.losssearch.Model.Index;
import io.sirix.losssearch.Model.Rec;
import io.sirix.losssearch.Model.Revision;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.BooleanValueNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.serialize.JsonSerializer;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.IOException;
import java.io.StringWriter;
import java.lang.ref.SoftReference;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.IntStream;

/** Compares one resource with its model: every revision, by every way to read it. */
final class Checker<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {

  /** The key of a part that a name does not have. */
  private static final int NO_NAME_KEY = -1;

  /** The store holds something else than the model. */
  static final class Wrong extends RuntimeException {
    Wrong(final String message) {
      super(message);
    }
  }

  private final ResourceSession<R, W> session;
  private final Model model;
  private final Random random;
  private final boolean json;
  private final ResourceConfiguration settings;
  /** By revision: key to record. */
  private final List<Map<Long, Rec>> byKey = new ByKey();
  /** TXN-909: what an own hash covers, and the own hash that was found for it. */
  private final Map<List<Object>, Long> ownHashes = new HashMap<>();
  /** The questions left out because a listed finding already answers them wrongly. */
  static final Set<String> SKIP = Set.of(System.getProperty("loss.skip", "").split(","));
  long comparedRevisions;
  long comparedRecords;
  long comparedIndexes;
  long comparedDiffs;
  long comparedTravels;
  /** The values that pages hold as columns too. */
  final Columns columns = new Columns();
  final XmlText xmlText = new XmlText();
  long comparedRecordedDiffs;
  long refusedRecords;

  Checker(final ResourceSession<R, W> session, final Model model, final long seed) {
    this.session = session;
    this.model = model;
    random = new Random(seed);
    json = session instanceof JsonResourceSession;
    settings = session.getResourceConfig();
  }

  static void same(final Object expected, final Object found, final String what) {
    if (!Objects.equals(expected, found)) {
      throw new Wrong(what + ": expected " + Model.brief(expected) + ", found " + Model.brief(found));
    }
  }

  private Map<Long, Rec> byKey(final int revision) {
    return byKey.get(revision);
  }

  /** The records of each revision by their key; a map is made again when memory was short. */
  private final class ByKey extends AbstractList<Map<Long, Rec>> {
    private final List<SoftReference<Map<Long, Rec>>> maps = new ArrayList<>();

    @Override
    public Map<Long, Rec> get(final int revision) {
      while (maps.size() <= revision) {
        maps.add(null);
      }
      final SoftReference<Map<Long, Rec>> kept = maps.get(revision);
      Map<Long, Rec> map = kept == null
          ? null
          : kept.get();
      if (map == null) {
        final Rec[] records = model.revisions.get(revision).records();
        map = HashMap.newHashMap(records.length);
        for (final Rec rec : records) {
          map.put(rec.key(), rec);
        }
        maps.set(revision, new SoftReference<>(map));
      }
      return map;
    }

    @Override
    public int size() {
      return model.revisions.size();
    }
  }

  void everything() {
    final int head = model.head();
    same(head, session.getMostRecentRevisionNumber(), "newest revision");
    history();
    final List<Integer> order = new ArrayList<>();
    for (int revision = 1; revision <= head; revision++) {
      order.add(revision);
    }
    Collections.shuffle(order, random);
    for (final int revision : order) {
      revision(revision);
    }
    if (head > 0) {
      nodeHistories();
      travels();
      for (int i = 0; !json && i < 8 && !SKIP.contains("xmltext"); i++) {
        xmlText.check((XmlResourceSession) session, i == 0
            ? head
            : 1 + random.nextInt(head));
      }
      for (int i = 0; json && i < 10; i++) {
        columns.check((JsonResourceSession) session, i == 0
            ? head
            : 1 + random.nextInt(head));
      }
      for (int i = 0; json && i < 6 && head > 1; i++) {
        final int one = 1 + random.nextInt(head);
        diff(one, i < 3
            ? Math.min(head, one + 1)
            : 1 + random.nextInt(head));
      }
      for (int i = 0; json && settings.storeDiffs() && i < 10 && head > 1; i++) {
        recorded(1 + random.nextInt(head - 1));
      }
    }
  }

  /** VER-205, TXN-310, VER-202. */
  void history() {
    if (model.head() == 0) {
      return;
    }
    final List<RevisionInfo> history = session.getHistory();
    final long[] micros = session.getHistoryTimestampsMicros();
    same(model.head(), history.size(), "length of the history");
    Instant before = null;
    for (int i = history.size() - 1; i >= 0; i--) {
      final RevisionInfo info = history.get(i);
      final int number = history.size() - i;
      same(number, info.getRevision(), "revision of the history");
      if (!Scenario.AVOID && !SKIP.contains("messages")) {
        same(model.revisions.get(number).message(), info.getCommitMessage().orElse(null),
            "message of revision " + number);
      }
      final Instant at = info.getRevisionTimestamp();
      if (before != null && !before.isBefore(at)) {
        throw new Wrong("revision " + number + " at " + at + " is not after " + before);
      }
      same(number, session.getRevisionNumber(at), "revision at " + at);
      if (before != null) {
        same(number - 1, session.getRevisionNumber(at.minusNanos(1000)), "revision before " + at);
      }
      before = at;
    }
    if (micros.length < model.head()) {
      throw new Wrong("only " + micros.length + " timestamps");
    }
  }

  void revision(final int number) {
    try (R trx = session.beginNodeReadOnlyTrx(number)) {
      same(number, trx.getRevisionNumber(), "revision number");
      final Revision revision = model.revisions.get(number);
      final String where = "revision " + number;
      document(trx, revision.records(), where);
      nameCounts(trx, revision, where);
      if (settings.withPathSummary && !SKIP.contains("paths")) {
        try (PathSummaryReader summary = session.openPathSummary(number)) {
          paths(summary, trx, revision, where);
          indexes(trx, summary, session.getRtxIndexController(number), revision, where);
        }
      }
      absent(trx, number, where);
      if (json) {
        serialized((JsonResourceSession) session, number, revision.records(), where);
      }
      comparedRevisions++;
    }
  }

  /** The same for the writer, whose cursor is a reader of the same kind. */
  @SuppressWarnings("unchecked")
  void own(final W writer, final Rec[] records, final String where) {
    document((R) writer, records, where);
  }

  /** Every record in document order, and a sample of the axes. */
  void document(final R trx, final Rec[] records, final String where) {
    final Map<Long, Long> hashes = settings.hashType == HashType.ROLLING
        ? new HashMap<>()
        : null;
    trx.moveToDocumentRoot();
    final Axis axis = new DescendantAxis(trx, IncludeSelf.NO);
    int at = 0;
    long structural = 0;
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      if (at >= records.length) {
        throw new Wrong(where + ": a node too many, key " + key + " kind " + trx.getKind());
      }
      final Rec rec = records[at++];
      if (key != rec.key()) {
        throw new Wrong(where + ": in document order at " + at + " expected " + Model.brief(rec) + ", found key " + key
            + " kind " + trx.getKind());
      }
      structural++;
      record(trx, rec, where, hashes);
      if (rec.kind() == Model.ELEMENT) {
        at = extras((XmlNodeReadOnlyTrx) trx, trx, records, at, where, hashes);
      }
    }
    if (at != records.length) {
      throw new Wrong(where + ": " + (records.length - at) + " records are missing, the first is "
          + Model.brief(records[at]));
    }
    comparedRecords += records.length;
    trx.moveToDocumentRoot();
    if (settings.hasDescendantCounts()) {
      same(structural, trx.getDescendantCount(), where + ": descendants of the document");
    }
    if (hashes != null) {
      hashes(trx, records, hashes, where);
    }
    if (records.length > 0) {
      axes(trx, records, where);
    }
  }

  private int extras(final XmlNodeReadOnlyTrx xml, final R trx, final Rec[] records, final int from, final String where,
      final Map<Long, Long> hashes) {
    final Rec owner = records[from - 1];
    int at = from;
    int namespaces = 0;
    int attributes = 0;
    while (at < records.length && records[at].kind() >= Model.ATTRIBUTE && records[at].parent() == owner.key()) {
      final Rec rec = records[at++];
      final boolean moved = rec.kind() == Model.NAMESPACE
          ? xml.moveToNamespace(namespaces++)
          : xml.moveToAttribute(attributes++);
      if (!moved || xml.getNodeKey() != rec.key()) {
        throw new Wrong(where + ": expected " + Model.brief(rec) + ", found key " + xml.getNodeKey());
      }
      record(trx, rec, where, hashes);
      xml.moveTo(owner.key());
    }
    same(namespaces, xml.getNamespaceCount(), where + ": namespaces of " + owner.key());
    same(attributes, xml.getAttributeCount(), where + ": attributes of " + owner.key());
    return at;
  }

  private static NodeKind kind(final Rec rec) {
    final boolean named = rec.name() != null;
    return switch (rec.kind()) {
      case Model.OBJECT -> named
          ? NodeKind.OBJECT_NAMED_OBJECT
          : NodeKind.OBJECT;
      case Model.ARRAY -> named
          ? NodeKind.OBJECT_NAMED_ARRAY
          : NodeKind.ARRAY;
      case Model.STRING -> named
          ? NodeKind.OBJECT_NAMED_STRING
          : NodeKind.STRING_VALUE;
      case Model.NUMBER -> named
          ? NodeKind.OBJECT_NAMED_NUMBER
          : NodeKind.NUMBER_VALUE;
      case Model.BOOLEAN -> named
          ? NodeKind.OBJECT_NAMED_BOOLEAN
          : NodeKind.BOOLEAN_VALUE;
      case Model.NULL -> named
          ? NodeKind.OBJECT_NAMED_NULL
          : NodeKind.NULL_VALUE;
      case Model.ELEMENT -> NodeKind.ELEMENT;
      case Model.TEXT -> NodeKind.TEXT;
      case Model.COMMENT -> NodeKind.COMMENT;
      case Model.PI -> NodeKind.PROCESSING_INSTRUCTION;
      case Model.ATTRIBUTE -> NodeKind.ATTRIBUTE;
      case Model.NAMESPACE -> NodeKind.NAMESPACE;
      default -> throw new IllegalStateException();
    };
  }

  /** A name as the model writes it: JSON the member name, XML {@code {uri}prefix:local}. */
  private String name(final R trx) {
    final QNm name = trx.getName();
    if (name == null) {
      return null;
    }
    return json
        ? name.getLocalName()
        : '{' + Objects.toString(name.getNamespaceURI(), "") + '}' + Objects.toString(name.getPrefix(), "") + ':'
            + Objects.toString(name.getLocalName(), "");
  }

  /** The own hash of an array also covers the key of its path node, which a move of an ancestor changes. */
  private final Map<Long, Long> arrayPaths = new HashMap<>();

  private void record(final R trx, final Rec rec, final String where, final Map<Long, Long> hashes) {
    final String at = where + ", key " + rec.key() + ": ";
    same(kind(rec), trx.getKind(), at + "kind");
    final String name = name(trx);
    if (!Objects.equals(rec.name(), name)) {
      throw new Wrong(at + "name, expected " + Model.brief(rec.name()) + ", found " + Model.brief(name));
    }
    switch (rec.kind()) {
      case Model.STRING, Model.TEXT, Model.COMMENT, Model.PI, Model.ATTRIBUTE -> {
        if (!rec.value().equals(trx.getValue())) {
          throw new Wrong(at + "value, expected " + Model.brief(rec.value()) + ", found " + Model.brief(trx.getValue()));
        }
      }
      case Model.NUMBER -> {
        final Number number = ((JsonNodeReadOnlyTrx) trx).getNumberValue();
        if (!Model.sameValue(rec.value(), number)) {
          throw new Wrong(at + "number, expected " + rec.value() + ", found " + number);
        }
      }
      case Model.BOOLEAN -> same(rec.value(), ((JsonNodeReadOnlyTrx) trx).getBooleanValue(), at + "boolean");
      default -> {
      }
    }
    same(rec.parent(), trx.getParentKey(), at + "parent");
    if (rec.kind() < Model.ATTRIBUTE) {
      same(rec.left(), trx.getLeftSiblingKey(), at + "left sibling");
      same(rec.right(), trx.getRightSiblingKey(), at + "right sibling");
      if (rec.kind() <= Model.ARRAY || rec.kind() == Model.ELEMENT) {
        same(rec.first(), trx.getFirstChildKey(), at + "first child");
        same(rec.last(), trx.getLastChildKey(), at + "last child");
        if (settings.storeChildCount()) {
          same(rec.childCount(), trx.getChildCount(), at + "child count");
        }
        if (settings.hasDescendantCounts()) {
          same(rec.descendants(), trx.getDescendantCount(), at + "descendant count");
        }
      }
    }
    if (!rec.vague() && !SKIP.contains("stamps")) {
      same(rec.lastModified() + "/" + rec.previous(),
          trx.getLastModifiedRevisionNumber() + "/" + trx.getPreviousRevisionNumber(),
          at + "last modified/previous revision");
    }
    if (hashes != null) {
      hashes.put(rec.key(), trx.getHash());
      if (rec.kind() == Model.ARRAY) {
        arrayPaths.put(rec.key(), trx.getPathNodeKey());
      }
    }
  }

  /** TXN-909 clauses 1 and 2: children are in the hash, and equal records have equal own hashes. */
  private void hashes(final R trx, final Rec[] records, final Map<Long, Long> hashes, final String where) {
    final Map<Long, Long> sums = new HashMap<>();
    for (final Rec rec : records) {
      sums.merge(rec.parent(), hashes.get(rec.key()), Long::sum);
    }
    for (final Rec rec : records) {
      final long own = hashes.get(rec.key()) - 77081L * sums.getOrDefault(rec.key(), 0L);
      final List<Object> covered = new ArrayList<>(List.of(rec.key(), rec.kind(), rec.parent(), rec.left(), rec.first(),
          rec.last(), rec.childCount(), rec.descendants()));
      covered.add(rec.name());
      covered.add(rec.value());
      covered.add(rec.kind() == Model.ARRAY
          ? arrayPaths.get(rec.key())
          : null);
      final Long known = ownHashes.putIfAbsent(covered, own);
      if (known != null && known != own) {
        throw new Wrong(where + ": hash of " + Model.brief(rec) + " is not the one of its fields and children, own hash "
            + own + " and before " + known);
      }
    }
  }

  // ----------------------------------------------------------------------------------------- axes

  private void axes(final R trx, final Rec[] records, final String where) {
    final Map<Long, List<Rec>> children = new HashMap<>();
    final List<Rec> structural = new ArrayList<>(records.length);
    final Map<Long, Integer> place = new HashMap<>();
    for (final Rec rec : records) {
      if (rec.kind() < Model.ATTRIBUTE) {
        children.computeIfAbsent(rec.parent(), _ -> new ArrayList<>()).add(rec);
        place.put(rec.key(), structural.size());
        structural.add(rec);
      }
    }
    for (int i = 0; i < 4; i++) {
      final Rec rec = structural.get(random.nextInt(structural.size()));
      final String at = where + ", axis from " + rec.key() + " ";
      final List<Rec> siblings = children.get(rec.parent());
      final int own = siblings.indexOf(rec);
      axis(trx, rec, new ChildAxisOf(), keys(children.getOrDefault(rec.key(), List.of())), at + "child");
      axis(trx, rec, FollowingSiblingAxis::new, keys(siblings.subList(own + 1, siblings.size())),
          at + "following-sibling");
      final List<Long> before = keys(siblings.subList(0, own));
      axis(trx, rec, PrecedingSiblingAxis::new, before, at + "preceding-sibling");
      final List<Long> ancestors = new ArrayList<>();
      for (long key = rec.parent(); key != 0; key = structural.get(place.get(key)).parent()) {
        ancestors.add(key);
      }
      ancestors.add(0L);
      axis(trx, rec, AncestorAxis::new, ancestors, at + "ancestor");
      final int from = place.get(rec.key());
      final int after = from + 1 + (int) rec.descendants();
      axis(trx, rec, DescendantAxis::new, keys(structural.subList(from + 1, after)), at + "descendant");
      if (json) {
        axis(trx, rec, JsonDescendantAxis::new, keys(structural.subList(from + 1, after)), at + "JSON descendant");
      }
      final LongArrayList batch = new LongArrayList();
      final List<Long> batches = new ArrayList<>();
      trx.moveTo(rec.key());
      final BatchDescendantAxis batched = new BatchDescendantAxis(trx, IncludeSelf.YES);
      while (batched.nextBatch(batch, 1 + random.nextInt(100)) > 0) {
        batches.addAll(batch);
      }
      same(keys(structural.subList(from, after)), batches, at + "descendant in batches");
      axis(trx, rec, FollowingAxis::new, keys(structural.subList(after, structural.size())), at + "following");
      final Set<Long> above = new HashSet<>(ancestors);
      final List<Long> preceding = new ArrayList<>();
      for (int p = from - 1; p >= 0; p--) {
        if (!above.contains(structural.get(p).key())) {
          preceding.add(structural.get(p).key());
        }
      }
      if (!SKIP.contains("preceding")) {
        axis(trx, rec, PrecedingAxis::new, preceding, at + "preceding");
      }
      final List<Long> post = new ArrayList<>();
      postOrder(rec, children, post);
      axis(trx, rec, cursor -> new PostOrderAxis(cursor, IncludeSelf.YES), post, at + "post order");
      trx.moveTo(rec.key());
      same(rec.last() >= 0, trx.moveToLastChild(), at + "to last child");
      same(rec.last() >= 0
          ? rec.last()
          : rec.key(), trx.getNodeKey(), at + "last child");
    }
  }

  /** A constructor reference to {@link ChildAxis} is ambiguous. */
  private static final class ChildAxisOf implements Function<NodeCursor, Axis> {
    @Override
    public Axis apply(final NodeCursor cursor) {
      return new ChildAxis(cursor);
    }
  }

  private static void postOrder(final Rec rec, final Map<Long, List<Rec>> children, final List<Long> into) {
    for (final Rec child : children.getOrDefault(rec.key(), List.of())) {
      postOrder(child, children, into);
    }
    into.add(rec.key());
  }

  private static List<Long> keys(final List<Rec> records) {
    final List<Long> keys = new ArrayList<>(records.size());
    records.forEach(rec -> keys.add(rec.key()));
    return keys;
  }

  private void axis(final R trx, final Rec from, final Function<NodeCursor, Axis> axis,
      final List<Long> expected, final String what) {
    trx.moveTo(from.key());
    final Axis found = axis.apply(trx);
    int at = 0;
    while (found.hasNext()) {
      final long key = found.nextLong();
      if (at >= expected.size() || expected.get(at) != key) {
        throw new Wrong(what + " at " + at + " of " + expected.size() + ": expected " + (at < expected.size()
            ? expected.get(at)
            : "the end") + ", found " + key);
      }
      at++;
    }
    same(expected.size(), at, what + ": nodes");
  }

  /** Nodes of other revisions are absent from this one. */
  private void absent(final R trx, final int number, final String where) {
    final Map<Long, Rec> here = byKey(number);
    final int other = 1 + random.nextInt(model.head());
    int asked = 0;
    for (final Long key : byKey(other).keySet()) {
      if (!here.containsKey(key) && asked++ < 200) {
        if (trx.moveTo(key)) {
          throw new Wrong(where + ": key " + key + " of revision " + other + " is not in the model, found "
              + trx.getKind() + " with parent " + trx.getParentKey());
        }
      }
    }
  }

  private void serialized(final JsonResourceSession jsonSession, final int number, final Rec[] records,
      final String where) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(jsonSession, out, number).build().call();
    if (records.length == 0) {
      same("null", out.toString(), where + ": text of an empty document");
      return;
    }
    final Map<Long, JsonElement> built = new HashMap<>();
    JsonElement root = null;
    for (final Rec rec : records) {
      final JsonElement element = switch (rec.kind()) {
        case Model.OBJECT -> new JsonObject();
        case Model.ARRAY -> new JsonArray();
        case Model.STRING -> new JsonPrimitive((String) rec.value());
        case Model.NUMBER -> new JsonPrimitive((Number) rec.value());
        case Model.BOOLEAN -> new JsonPrimitive((Boolean) rec.value());
        default -> JsonNull.INSTANCE;
      };
      built.put(rec.key(), element);
      if (rec.parent() == 0) {
        root = element;
      } else if (rec.name() != null) {
        built.get(rec.parent()).getAsJsonObject().add(rec.name(), element);
      } else {
        built.get(rec.parent()).getAsJsonArray().add(element);
      }
    }
    final JsonElement found = JsonParser.parseString(out.toString());
    if (!equal(root, found)) {
      throw new Wrong(where + ": the serialized text is another document");
    }
  }

  private static boolean equal(final JsonElement one, final JsonElement other) {
    if (one instanceof JsonArray array && other instanceof JsonArray otherArray) {
      if (array.size() != otherArray.size()) {
        return false;
      }
      for (int i = 0; i < array.size(); i++) {
        if (!equal(array.get(i), otherArray.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (one instanceof JsonObject object && other instanceof JsonObject otherObject) {
      return List.copyOf(object.keySet()).equals(List.copyOf(otherObject.keySet()))
          && object.keySet().stream().allMatch(name -> equal(object.get(name), otherObject.get(name)));
    }
    if (one.isJsonPrimitive() && one.getAsJsonPrimitive().isNumber() && other.isJsonPrimitive()
        && other.getAsJsonPrimitive().isNumber()) {
      return new BigDecimal(one.getAsString()).compareTo(new BigDecimal(other.getAsString())) == 0;
    }
    return one.equals(other);
  }

  // --------------------------------------------------------------------------------- path summary

  /** What the specification says about one class of paths (TXN-911). */
  private static final class PathClass {
    long references;
    final Set<String> children = new HashSet<>();
    long below;
  }

  private static String step(final Rec rec) {
    return switch (rec.kind()) {
      case Model.ELEMENT -> "/E" + rec.name();
      case Model.ATTRIBUTE -> "/A" + rec.name();
      case Model.NAMESPACE -> "/N" + rec.name();
      case Model.PI -> "/P" + rec.name();
      default -> "/F" + rec.name();
    };
  }

  /** The path of every record that has one; of the others the path of the closest ancestor. */
  private static Map<Long, String> pathsOf(final Rec[] records, final Map<String, PathClass> classes) {
    final Map<Long, String> paths = new HashMap<>();
    paths.put(0L, "");
    for (final Rec rec : records) {
      String path = paths.get(rec.parent());
      if (rec.name() != null) {
        path = enter(classes, path, step(rec));
      }
      if (rec.kind() == Model.ARRAY) {
        path = enter(classes, path, "/[]");
      }
      paths.put(rec.key(), path);
    }
    for (final String path : classes.keySet()) {
      final String above = parentOf(path);
      if (above != null) {
        classes.get(above).children.add(path);
      }
    }
    return paths;
  }

  private static String enter(final Map<String, PathClass> classes, final String above, final String step) {
    final String path = above + '\u0001' + step;
    classes.computeIfAbsent(path, _ -> new PathClass()).references++;
    return path;
  }

  private static String parentOf(final String path) {
    final int cut = path.lastIndexOf('\u0001');
    return cut <= 0
        ? null
        : path.substring(0, cut);
  }

  /** The dictionaries count each part of a name as often as a record has it (FMT-502). */
  private void nameCounts(final R trx, final Revision revision, final String where) {
    final Map<Long, Long> uses = new HashMap<>();
    final Map<Long, String> names = new HashMap<>();
    for (final Rec rec : revision.records()) {
      if (rec.name() == null || !trx.moveTo(rec.key())) {
        continue;
      }
      if (trx instanceof final XmlNodeReadOnlyTrx xml) {
        final NodeKind kind = xml.getKind();
        use(NodeKind.NAMESPACE, xml.getURIKey(), rec, uses, names);
        use(kind, xml.getPrefixKey(), rec, uses, names);
        use(kind, xml.getLocalNameKey(), rec, uses, names);
      } else {
        use(NodeKind.OBJECT_NAMED_OBJECT, ((JsonNodeReadOnlyTrx) trx).getNameKey(), rec, uses, names);
      }
    }
    for (final Map.Entry<Long, Long> use : uses.entrySet()) {
      final int key = (int) (long) use.getKey();
      final NodeKind kind = NodeKind.getKind((byte) (use.getKey() >>> 32));
      same(use.getValue(), (long) trx.getStorageEngineReader().getNameCount(key, kind),
          where + ": count of " + kind + " name " + names.get(use.getKey()));
    }
  }

  private static void use(final NodeKind kind, final int key, final Rec rec, final Map<Long, Long> uses,
      final Map<Long, String> names) {
    if (key != NO_NAME_KEY) {
      final long entry = (long) kind.getId() << 32 | key & 0xFFFF_FFFFL;
      uses.merge(entry, 1L, Long::sum);
      names.put(entry, Model.brief((Object) rec.name()));
    }
  }

  private void paths(final PathSummaryReader summary, final R trx, final Revision revision, final String where) {
    final Map<String, PathClass> classes = new TreeMap<>();
    final Map<Long, String> paths = pathsOf(revision.records(), classes);
    for (final String path : classes.keySet()) {
      for (String above = parentOf(path); above != null; above = parentOf(above)) {
        classes.get(above).below++;
      }
    }
    final Map<Long, String> found = new HashMap<>();
    found.put(0L, "");
    final Map<String, Long> references = new TreeMap<>();
    summary.moveToDocumentRoot();
    final Axis axis = new DescendantAxis(summary);
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      final QNm name = summary.getName();
      final String full = name == null
          ? null
          : '{' + Objects.toString(name.getNamespaceURI(), "") + '}' + Objects.toString(name.getPrefix(), "") + ':'
              + Objects.toString(name.getLocalName(), "");
      final String step = switch (summary.getPathKind()) {
        case ELEMENT -> "/E" + full;
        case ATTRIBUTE -> "/A" + full;
        case NAMESPACE -> "/N" + full;
        case PROCESSING_INSTRUCTION -> "/P" + full;
        case ARRAY -> "/[]";
        default -> "/F" + name.getLocalName();
      };
      final String above = found.get(summary.getParentKey());
      if (above == null) {
        throw new Wrong(where + ": path node " + key + " has an unknown parent " + summary.getParentKey());
      }
      final String path = above + '\u0001' + step;
      found.put(key, path);
      if (references.put(path, (long) summary.getReferences()) != null) {
        throw new Wrong(where + ": two path nodes for " + path);
      }
      final PathClass expected = classes.get(path);
      if (expected == null) {
        throw new Wrong(where + ": path " + path + " is not in the document, references " + summary.getReferences());
      }
      same(expected.references, (long) summary.getReferences(), where + ": references of path " + path);
      same((int) path.chars().filter(c -> c == '\u0001').count(), summary.getLevel(), where + ": level of " + path);
      if (settings.storeChildCount()) {
        same((long) expected.children.size(), summary.getChildCount(), where + ": children of path " + path);
      }
      if (settings.hasDescendantCounts()) {
        same(expected.below, summary.getDescendantCount(), where + ": descendants of path " + path);
      }
    }
    if (references.size() != classes.size()) {
      final Set<String> missing = new TreeSet<>(classes.keySet());
      missing.removeAll(references.keySet());
      throw new Wrong(where + ": paths are missing: " + Model.brief(missing));
    }
    for (final Rec rec : revision.records()) {
      if (rec.name() != null || rec.kind() == Model.ARRAY) {
        if (!trx.moveTo(rec.key())) {
          throw new Wrong(where + ": no record " + rec.key());
        }
        final String path = found.get(trx.getPathNodeKey());
        final String expected = paths.get(rec.key());
        final String named = rec.kind() == Model.ARRAY
            ? parentOf(expected)
            : null;
        if (!expected.equals(path) && !(named != null && named.equals(path) && rec.name() != null)) {
          throw new Wrong(where + ": key " + rec.key() + " names path node " + trx.getPathNodeKey() + " " + path
              + ", its path is " + expected);
        }
      }
    }
  }

  // -------------------------------------------------------------------------------------- indexes

  void indexes(final R trx, final PathSummaryReader summary, final IndexController<R, W> controller,
      final Revision revision, final String where) {
    final Set<IndexDef> declared = controller.getIndexes().getIndexDefs();
    final Set<String> expected = new TreeSet<>();
    revision.indexes().forEach(index -> expected.add(index.type() + index.id()));
    final Set<String> found = new TreeSet<>();
    declared.forEach(index -> found.add(index.getType().name() + index.getID()));
    same(expected, found, where + ": declared indexes");
    if (revision.indexes().isEmpty()) {
      return;
    }
    final Map<Long, String> paths = pathsOf(revision.records(), new HashMap<>());
    shown = byKey(revision.number());
    final StorageEngineReader reader = trx.getStorageEngineReader();
    for (final Index index : revision.indexes()) {
      final IndexDef definition = declared.stream()
                                          .filter(def -> def.getType().name().equals(index.type())
                                              && def.getID() == index.id())
                                          .findFirst()
                                          .orElseThrow();
      final String what = where + ", index " + index.type() + ' ' + index.id() + ' ' + index.content() + ' '
          + index.paths();
      switch (definition.getType()) {
        case NAME -> names(reader, controller, definition, revision, what);
        case PATH -> pathIndex(reader, controller, definition, index, revision, paths, what, trx);
        case CAS -> values(reader, controller, definition, index, revision, paths, what, trx);
        case PROJECTION -> projection(reader, index, revision, what);
        case VALIDTIME -> validTime(reader, index, revision, what);
        default -> throw new IllegalStateException(index.type());
      }
      comparedIndexes++;
    }
  }

  private static List<Set<Long>> sets(final Iterator<NodeReferences> found) {
    final List<Set<Long>> sets = new ArrayList<>();
    while (found.hasNext()) {
      final Set<Long> set = new TreeSet<>();
      final var keys = found.next().nodeKeyIterator();
      while (keys.hasNext()) {
        set.add(keys.next());
      }
      if (!set.isEmpty()) {
        sets.add(set);
      }
    }
    return sets;
  }

  /** The records of the revision that is being read, to name them in a message. */
  private Map<Long, Rec> shown = Map.of();

  private String shown(final Set<Long> keys) {
    final StringBuilder text = new StringBuilder();
    keys.stream().limit(3).forEach(key -> text.append("\n  ").append(Model.brief(shown.get(key))));
    return text.toString();
  }

  private void sameSets(final Collection<Set<Long>> expected, final List<Set<Long>> found, final String what) {
    final Map<Set<Long>, Integer> counts = new HashMap<>();
    expected.forEach(set -> counts.merge(set, 1, Integer::sum));
    for (final Set<Long> set : found) {
      if (counts.merge(set, -1, Integer::sum) < 0) {
        final Set<Long> all = new TreeSet<>();
        expected.forEach(all::addAll);
        final Set<Long> got = new TreeSet<>();
        found.forEach(got::addAll);
        final Set<Long> missing = new TreeSet<>(all);
        missing.removeAll(got);
        got.removeAll(all);
        throw new Wrong(what + ": entry " + Model.brief(set) + " is not expected; keys missing " + Model.brief(missing)
            + ", keys too many " + Model.brief(got) + ", entries " + found.size() + " of " + expected.size()
            + shown(set));
      }
    }
    if (found.size() != expected.size()) {
      final Set<Set<Long>> missing = new HashSet<>(expected);
      missing.removeAll(new HashSet<>(found));
      throw new Wrong(what + ": " + found.size() + " entries of " + expected.size() + ", missing "
          + Model.brief(missing) + (missing.isEmpty()
              ? ""
              : shown(missing.iterator().next())));
    }
  }

  private void names(final StorageEngineReader reader, final IndexController<R, W> controller, final IndexDef definition,
      final Revision revision, final String what) {
    final Map<String, Set<Long>> expected = new HashMap<>();
    for (final Rec rec : revision.records()) {
      if (rec.name() != null && rec.kind() != Model.NAMESPACE) {
        expected.computeIfAbsent(rec.name(), _ -> new TreeSet<>()).add(rec.key());
      }
    }
    sameSets(expected.values(), sets(controller.openNameIndex(reader, definition, new NameFilter(Set.of(), Set.of()))),
        what);
    final List<String> all = new ArrayList<>(new TreeSet<>(expected.keySet()));
    for (int i = 0; json && i < 3 && !all.isEmpty(); i++) {
      final String name = all.get(random.nextInt(all.size()));
      sameSets(List.of(expected.get(name)),
          sets(controller.openNameIndex(reader, definition, new NameFilter(Set.of(new QNm(name)), Set.of()))),
          what + " name " + Model.brief(name));
    }
  }

  private static String readable(final String path) {
    final StringBuilder text = new StringBuilder();
    for (final String step : path.split("\u0001")) {
      if (!step.isEmpty()) {
        text.append('/').append(step.equals("/[]")
            ? "[]"
            : step.charAt(1) == 'A'
                ? '@' + local(step)
                : local(step));
      }
    }
    return text.toString();
  }

  private static String local(final String step) {
    final String name = step.substring(2);
    if (!name.startsWith("{")) {
      return name;
    }
    final String prefixed = name.substring(name.indexOf('}') + 1);
    return prefixed.startsWith(":")
        ? prefixed.substring(1)
        : prefixed;
  }

  private void pathIndex(final StorageEngineReader reader, final IndexController<R, W> controller,
      final IndexDef definition, final Index index, final Revision revision, final Map<Long, String> paths,
      final String what, final R trx) {
    final Map<String, Set<Long>> expected = new HashMap<>();
    for (final Rec rec : revision.records()) {
      final String path = paths.get(rec.key());
      if (rec.name() != null || rec.kind() == Model.ARRAY) {
        entry(expected, index, path, "", rec.key());
        if (rec.kind() == Model.ARRAY && rec.name() != null) {
          entry(expected, index, path.substring(0, path.lastIndexOf('\u0001')), "", rec.key());
        }
      }
    }
    sameSets(expected.values(), sets(controller.openPathIndex(reader, definition, null)), what);
    final List<String> all = new ArrayList<>(new TreeSet<>(expected.keySet()));
    for (int i = 0; json && i < 2 && !all.isEmpty(); i++) {
      final String path = all.get(random.nextInt(all.size()));
      final String text = readable(path.substring(0, path.length() - 1));
      if (plain(text)) {
        sameSets(List.of(expected.get(path)),
            sets(controller.openPathIndex(reader, definition, controller.createPathFilter(Set.of(text), trx))),
            what + " path " + text);
      }
    }
  }

  private static boolean plain(final String path) {
    return path.length() < 200 && path.chars().allMatch(c -> c < 128 && (Character.isLetterOrDigit(c) || "/[]".indexOf(c) >= 0));
  }

  private static void entry(final Map<String, Set<Long>> into, final Index index, final String path, final String value,
      final long key) {
    if (index.paths().isEmpty() || index.paths().contains(readable(path))) {
      into.computeIfAbsent(path + '\u0002' + value, _ -> new TreeSet<>()).add(key);
    }
  }

  /** The value as a key of a CAS index of this type, or null when the index leaves it out. */
  private static Comparable<?> casKey(final Index index, final Rec rec) {
    if (rec.value() == null || rec.kind() == Model.NULL || rec.kind() == Model.NAMESPACE) {
      return null;
    }
    if (index.content().equals("STR")) {
      return rec.value().toString();
    }
    if (rec.kind() == Model.BOOLEAN) {
      return null;
    }
    final Number number = rec.value() instanceof Number given
        ? given
        : cast((String) rec.value(), index.content());
    if (number == null) {
      return null;
    }
    if (index.content().equals("DBL")) {
      return number.doubleValue() + 0.0; // one key for both zeros
    }
    final BigDecimal exact = new BigDecimal(number.toString());
    if (exact.stripTrailingZeros().scale() > 0) {
      return null;
    }
    return exact.stripTrailingZeros();
  }

  /** What a cast of the query language makes of a text, or null when it refuses. */
  private static Number cast(final String text, final String type) {
    try {
      final Numeric number = (Numeric) Cast.cast(null, new Str(text), type.equals("DBL")
          ? Type.DBL
          : Type.INR);
      return type.equals("DBL")
          ? (Number) number.doubleValue()
          : number.decimalValue();
    } catch (final QueryException | NumberFormatException e) {
      return null;
    }
  }

  private static boolean edge(final Comparable<?> value) {
    return value instanceof BigDecimal exact && exact.abs().compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) >= 0;
  }

  /** An integer index keeps every integer beyond 64 bits at the end of the range, on purpose. */
  private static String number(final Comparable<?> value) {
    return value instanceof BigDecimal exact
        ? exact.max(BigDecimal.valueOf(Long.MIN_VALUE))
               .min(BigDecimal.valueOf(Long.MAX_VALUE))
               .stripTrailingZeros()
               .toString()
        : value.toString();
  }

  /** A key holds the beginning of a long text, so long texts that begin alike may share an entry. */
  private static String shortened(final String value) {
    return value.length() > 200
        ? value.substring(0, 200) + '\u0003'
        : value;
  }

  private static List<Set<Long>> joined(final Map<String, Set<Long>> expected, final List<Set<Long>> found) {
    final Map<Long, String> byKey = new HashMap<>();
    expected.forEach((entry, keys) -> {
      if (entry.endsWith("\u0003")) {
        keys.forEach(key -> byKey.put(key, entry));
      }
    });
    final Map<String, Set<Long>> longOnes = new HashMap<>();
    final List<Set<Long>> sets = new ArrayList<>();
    for (final Set<Long> set : found) {
      final String entry = byKey.get(set.iterator().next());
      if (entry == null) {
        sets.add(set);
      } else {
        longOnes.computeIfAbsent(entry, _ -> new TreeSet<>()).addAll(set);
      }
    }
    sets.addAll(longOnes.values());
    return sets;
  }

  private PCRCollector collector(final R trx) {
    return json
        ? new JsonPCRCollector((JsonNodeReadOnlyTrx) trx)
        : new XmlPCRCollector((XmlNodeReadOnlyTrx) trx);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private void values(final StorageEngineReader reader, final IndexController<R, W> controller,
      final IndexDef definition, final Index index, final Revision revision, final Map<Long, String> paths,
      final String what, final R trx) {
    final Map<String, Set<Long>> expected = new HashMap<>();
    final Map<Long, Comparable> keys = new HashMap<>();
    for (final Rec rec : revision.records()) {
      final Comparable<?> value = casKey(index, rec);
      if (value != null) {
        final String path = paths.get(rec.key());
        entry(expected, index, path, value instanceof BigDecimal || value instanceof Double
            ? number(value)
            : shortened(value.toString()), rec.key());
        if (index.paths().isEmpty() || index.paths().contains(readable(path))) {
          keys.put(rec.key(), value);
        }
      }
    }
    final List<Set<Long>> full = sets(controller.openCASIndex(reader, definition, (CASFilter) null));
    sameSets(expected.values(), joined(expected, full), what);
    if (keys.isEmpty() || index.paths().size() != 1) {
      return;
    }
    if (!"STR".equals(index.content())) {
      Comparable last = null;
      for (final Set<Long> set : full) {
        final Comparable value = keys.get(set.iterator().next());
        if (last != null && last.compareTo(value) >= 0 && !number(last).equals(number(value))) {
          throw new Wrong(what + ": a full scan gives " + value + " after " + last);
        }
        last = value;
      }
    }
    final List<Comparable> all = new ArrayList<>(new TreeSet<>(keys.values()));
    final Set<String> path = Set.of(index.paths().getFirst());
    final Comparator<Comparable> order = Comparator.naturalOrder();
    for (int i = 0; i < 3; i++) {
      final Comparable low = all.get(random.nextInt(all.size()));
      final Comparable high = all.get(random.nextInt(all.size()));
      if (low.equals(Double.NaN) || high.equals(Double.NaN)) {
        continue; // a comparison with it is never true
      }
      if (index.content().equals("INR") && (edge(low) || edge(high))) {
        continue; // the keys at both ends of the range are candidates, which a query looks at again
      }
      final SearchMode mode = SearchMode.values()[random.nextInt(SearchMode.values().length)];
      final Set<Long> point = new TreeSet<>();
      keys.forEach((key, value) -> {
        final int c = order.compare(value, low);
        if (switch (mode) {
          case GREATER -> c > 0;
          case GREATER_OR_EQUAL -> c >= 0;
          case LOWER -> c < 0;
          case LOWER_OR_EQUAL -> c <= 0;
          case EQUAL -> c == 0;
        }) {
          point.add(key);
        }
      });
      same(point,
          union(sets(controller.openCASIndex(reader, definition,
              controller.createCASFilter(path, atomic(low), mode, collector(trx))))),
          what + ": " + mode + ' ' + Model.brief(low));
      final boolean swap = order.compare(low, high) > 0;
      final Comparable min = swap
          ? high
          : low;
      final Comparable max = swap
          ? low
          : high;
      final boolean withMin = random.nextBoolean();
      final boolean withMax = random.nextBoolean();
      final Set<Long> range = new TreeSet<>();
      keys.forEach((key, value) -> {
        final int toMin = order.compare(value, min);
        final int toMax = order.compare(value, max);
        if ((toMin > 0 || withMin && toMin == 0) && (toMax < 0 || withMax && toMax == 0)) {
          range.add(key);
        }
      });
      same(range,
          union(sets(controller.openCASIndex(reader, definition,
              controller.createCASFilterRange(path, atomic(min), atomic(max), withMin, withMax, collector(trx))))),
          what + ": range " + Model.brief(min) + (withMin
              ? " (incl)"
              : "") + " to " + Model.brief(max) + (withMax
                  ? " (incl)"
                  : ""));
    }
  }

  private static Set<Long> union(final List<Set<Long>> sets) {
    final Set<Long> union = new TreeSet<>();
    sets.forEach(union::addAll);
    return union;
  }

  private static Atomic atomic(final Comparable<?> value) {
    return switch (value) {
      case String text -> new Str(text);
      case Double number -> new Dbl(number);
      case BigDecimal number -> new Int(number);
      default -> throw new IllegalStateException();
    };
  }

  // ----------------------------------------------------------------- projection and valid time

  /** The items of the root array, each as name to record; an item that is no object has no fields. */
  private static Map<Long, Map<String, Rec>> rows(final Rec[] records) {
    final Map<Long, Map<String, Rec>> rows = new LinkedHashMap<>();
    for (int i = 1; i < records.length; i++) {
      final Rec rec = records[i];
      if (rec.parent() == records[0].key()) {
        rows.put(rec.key(), new HashMap<>());
      } else if (rec.name() != null && rows.containsKey(rec.parent())) {
        rows.get(rec.parent()).put(rec.name(), rec);
      }
    }
    return rows;
  }

  long staleProjections;
  long servedProjections;
  /** Projections whose row groups are not simply numbered from one. */
  long splitProjections;

  private void projection(final StorageEngineReader reader, final Index index, final Revision revision,
      final String what) {
    final Rec[] records = revision.records();
    final Map<Long, Map<String, Rec>> rows = records.length > 0 && records[0].kind() == Model.ARRAY
        ? rows(records)
        : Map.of();
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, index.id()));
    if (metadata == null || metadata.isStale()) {
      staleProjections++;
      return;
    }
    servedProjections++;
    final List<String> columns = index.paths().subList(1, index.paths().size());
    final Map<Long, String> found = new LinkedHashMap<>();
    // A group that was split or emptied leaves its number behind, so the numbers in use are asked for.
    final int[] groups = ProjectionIndexFences.readPhysicalOrder(reader, index.id(), metadata.rowGroupCount());
    if (groups.length > 1 && !IntStream.range(0, groups.length).allMatch(at -> groups[at] == at + 1)) {
      splitProjections++;
    }
    for (final int group : groups) {
      final byte[] stored = ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, index.id(), group);
      if (stored == null) {
        throw new Wrong(what + ": row group " + group + " of " + metadata.rowGroupCount() + " cannot be read");
      }
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(stored);
      for (int row = 0; row < page.getRowCount(); row++) {
        final Map<String, Rec> expected = rows.get(page.recordKeys()[row]);
        if (expected == null) {
          throw new Wrong(what + ": a row for " + described(records, page.recordKeys()[row]) + ", which is no record");
        }
        final StringBuilder line = new StringBuilder();
        for (int column = 0; column < columns.size(); column++) {
          final String name = columns.get(column).substring(columns.get(column).lastIndexOf('/') + 1);
          final Rec rec = expected.get(name);
          final String type = index.content().split(",")[column];
          final boolean present = (page.presenceColumnBits(column)[row >>> 6] & 1L << (row & 63)) != 0;
          final Object cell = present
              ? cell(reader, metadata, page, column, row)
              : null;
          final Object value = rec == null
              ? null
              : fitting(type, rec);
          if (rec != null && value == null) {
            // A value the column cannot hold: the column says so, and no reader uses the cell.
            continue;
          }
          if (cell instanceof String text && text.equals("segment")) {
            same(true, value != null, what + ": presence of " + name + " in row " + page.recordKeys()[row]);
          } else {
            same(value, cell, what + ": " + name + " in row " + page.recordKeys()[row]);
          }
        }
        if (found.put(page.recordKeys()[row], line.toString()) != null) {
          throw new Wrong(what + ": two rows for " + page.recordKeys()[row]);
        }
      }
    }
    if (found.size() != rows.size()) {
      final Set<Long> missing = new TreeSet<>(rows.keySet());
      missing.removeAll(found.keySet());
      if (Scenario.AVOID && Arrays.stream(records)
                                  .filter(rec -> missing.contains(rec.key()))
                                  .allMatch(rec -> rec.kind() == Model.ARRAY)) {
        return;
      }
      throw new Wrong(what + ": " + found.size() + " rows for " + rows.size() + " records, missing "
          + Model.brief(missing));
    }
    if (!List.copyOf(found.keySet()).equals(List.copyOf(rows.keySet()))) {
      throw new Wrong(what + ": the rows are not in the order of the records: " + Model.brief(found.keySet()));
    }
  }

  private static String described(final Rec[] records, final long key) {
    for (final Rec rec : records) {
      if (rec.key() == key) {
        return Model.brief(rec) + " below " + described(records, rec.parent());
      }
    }
    return "key " + key + " (not in the document)";
  }

  private static Object fitting(final String type, final Rec rec) {
    return switch (type) {
      case "LON" -> rec.value() instanceof Integer || rec.value() instanceof Long
          ? ((Number) rec.value()).longValue()
          : null;
      case "STR" -> rec.kind() == Model.STRING
          ? rec.value()
          : null;
      case "BOOL" -> rec.kind() == Model.BOOLEAN
          ? rec.value()
          : null;
      default -> throw new IllegalStateException(type);
    };
  }

  private static Object cell(final StorageEngineReader reader, final ProjectionIndexMetadata metadata,
      final ProjectionIndexRowGroupPage page, final int column, final int row) {
    final byte kind = page.columnKind(column);
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN) {
      return (page.booleanColumnBits(column)[row >>> 6] & 1L << (row & 63)) != 0;
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      return new String(page.stringDictionary(column)[page.stringDictIdColumn(column)[row]], StandardCharsets.UTF_8);
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL) {
      return GlobalValueDictionary.value(metadata.valueDictionaryHeaderKey(column),
          (int) page.numericColumn(column)[row], reader);
    }
    return kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT
        ? "segment"
        : page.numericColumn(column)[row];
  }

  private void validTime(final StorageEngineReader reader, final Index index, final Revision revision,
      final String what) {
    final Rec[] records = revision.records();
    // The fields are those of the resource settings, so an object counts wherever it is.
    final Map<Long, Map<String, Rec>> rows = new HashMap<>();
    for (final Rec rec : records) {
      if (rec.kind() == Model.OBJECT) {
        rows.put(rec.key(), new HashMap<>());
      }
      if (rec.name() != null && rows.containsKey(rec.parent())) {
        rows.get(rec.parent()).put(rec.name(), rec);
      }
    }
    final IntervalDomain domain = new IntervalDomain();
    for (int i = 0; i < 4; i++) {
      final Instant at = Instant.parse("2020-01-01T00:00:00Z").plusSeconds(random.nextInt(400) * 86_400L);
      final Set<Long> expected = new TreeSet<>();
      rows.forEach((key, fields) -> {
        final Instant from = instant(fields.get("from"));
        final Instant to = instant(fields.get("to"));
        if ((from != null || to != null) && (from == null || !from.isAfter(at)) && (to == null || to.isAfter(at))) {
          expected.add(key);
        }
      });
      final Set<Long> found = new TreeSet<>();
      ValidTimeIntervalIndexFactory.createReaderTree(reader, index.id(), domain)
                                   .stabHalfOpen(domain.toDomain(at.toEpochMilli()), found::add);
      if (!expected.equals(found)) {
        final Set<Long> odd = new TreeSet<>(found);
        odd.removeAll(expected);
        throw new Wrong(what + " at " + at + ": expected " + Model.brief(expected) + ", found " + Model.brief(found) + (odd
                                                                                                                         .isEmpty()
            ? ""
            : ", too many: " + described(records, odd.iterator().next())));
      }
    }
  }

  private static Instant instant(final Rec rec) {
    if (rec == null || rec.kind() != Model.STRING || !((String) rec.value()).startsWith("20")) {
      return null;
    }
    return Instant.parse((String) rec.value());
  }

  // --------------------------------------------------------------------------- histories and diffs

  /** VER-207 for a sample of nodes. */
  void nodeHistories() {
    if (!json || !settings.storeNodeHistory() || SKIP.contains("histories")) {
      return;
    }
    final int head = model.head();
    final List<Long> keys = new ArrayList<>();
    for (int revision = 1; revision <= head; revision++) {
      keys.addAll(byKey.get(revision).keySet());
    }
    for (int i = 0; i < 60 && !keys.isEmpty(); i++) {
      final long key = keys.get(random.nextInt(keys.size()));
      boolean vague = false;
      for (int revision = 1; revision <= head; revision++) {
        final Rec rec = byKey.get(revision).get(key);
        vague |= rec != null && rec.vague();
      }
      if (!vague) {
        same(Arrays.toString(model.history(key, head, byKey)), Arrays.toString(session.getRecordChangeRevisions(key)),
            "revisions in which key " + key + " changed");
      }
    }
  }

  /** VER-208 and VER-207: some nodes through time, by every temporal axis and by both history scans. */
  private void travels() {
    if (SKIP.contains("travels")) {
      return;
    }
    final int head = model.head();
    for (int i = 0; i < 6; i++) {
      final int start = 1 + random.nextInt(head);
      final List<Long> keys = new ArrayList<>(byKey.get(start).keySet());
      if (keys.isEmpty()) {
        continue;
      }
      Collections.sort(keys);
      travel(start, keys.get(random.nextInt(keys.size())), 1 + random.nextInt(head));
    }
  }

  private void travel(final int start, final long key, final int bound) {
    final int head = model.head();
    final List<Integer> all = new ArrayList<>();
    for (int revision = 1; revision <= head; revision++) {
      if (byKey.get(revision).containsKey(key)) {
        all.add(revision);
      }
    }
    final List<Integer> future = all.stream().filter(revision -> revision > start).toList();
    final List<Integer> futureSelf = all.stream().filter(revision -> revision >= start).toList();
    final List<Integer> past = all.reversed().stream().filter(revision -> revision < start).toList();
    final List<Integer> pastSelf = all.reversed().stream().filter(revision -> revision <= start).toList();
    try (R trx = session.beginNodeReadOnlyTrx(start)) {
      trx.moveTo(key);
      final String at = "key " + key + " from revision " + start + ", ";
      yields(new AllTimeAxis<>(session, trx), all, key, at + "all times");
      yields(new PrefetchedAllTimeAxis<>(session, trx), all, key, at + "all times, prefetched");
      yields(new PrefetchedAllTimeAxis<>(session, trx, bound),
          all.stream().filter(revision -> revision <= bound).toList(), key, at + "all times up to " + bound);
      yields(new FutureAxis<>(session, trx), future, key, at + "future");
      yields(new FutureAxis<>(session, trx, IncludeSelf.YES), futureSelf, key, at + "future or self");
      yields(new PrefetchedFutureAxis<>(session, trx, IncludeSelf.YES), futureSelf, key,
          at + "future or self, prefetched");
      yields(new PastAxis<>(session, trx), past, key, at + "past");
      yields(new PastAxis<>(session, trx, IncludeSelf.YES), pastSelf, key, at + "past or self");
      yields(new PrefetchedPastAxis<>(session, trx), past, key, at + "past, prefetched");
      yields(new NextAxis<>(session, trx), all.contains(start + 1)
          ? List.of(start + 1)
          : List.of(), key, at + "next");
      yields(new PreviousAxis<>(session, trx), all.contains(start - 1)
          ? List.of(start - 1)
          : List.of(), key, at + "previous");
      yields(new FirstAxis<>(session, trx), all.contains(1)
          ? List.of(1)
          : List.of(), key, at + "first");
      yields(new LastAxis<>(session, trx), all.contains(head)
          ? List.of(head)
          : List.of(), key, at + "last");
      final boolean stored = json && settings.storeNodeHistory();
      final boolean vague = all.stream().anyMatch(revision -> byKey.get(revision).get(key).vague());
      if (stored && !vague && !SKIP.contains("histories")) {
        same(Arrays.toString(model.history(key, start, byKey)),
            Arrays.toString(RecordRevisionsLookup.revisionsFor(trx, key)), at + "changes up to there");
      }
      scans(key, all, stored, vague);
      comparedTravels++;
    }
  }

  private void yields(final AbstractTemporalAxis<R, W> axis, final List<Integer> expected, final long key,
      final String what) {
    final List<Integer> found = new ArrayList<>();
    try (axis) {
      while (axis.hasNext()) {
        try (R trx = axis.next()) {
          final int revision = trx.getRevisionNumber();
          found.add(revision);
          same(key, trx.getNodeKey(), what + ": node in revision " + revision);
          final Rec rec = byKey.get(revision).get(key);
          if (rec != null) {
            record(trx, rec, what + ", revision " + revision, null);
          }
        }
      }
    }
    same(expected.toString(), found.toString(), what);
  }

  private void scans(final long key, final List<Integer> all, final boolean stored, final boolean vague) {
    final List<Integer> visited = new ArrayList<>();
    session.scanRecordHistory(key, (revision, record) -> {
      visited.add(revision);
      scanned(key, revision, record);
    });
    if (!stored) {
      same(all.toString(), visited.toString(), "scan of the history of key " + key);
    } else if (!vague && !SKIP.contains("histories")) {
      final List<Integer> expected = Arrays.stream(model.history(key, model.head(), byKey))
                                           .boxed()
                                           .filter(all::contains)
                                           .toList();
      same(expected.toString(), visited.toString(), "scan of the history of key " + key);
    }
    final List<Integer> covered = new ArrayList<>();
    session.scanValueRuns(key, (from, to, record) -> {
      for (int revision = from; revision <= to; revision++) {
        covered.add(revision);
        scanned(key, revision, record);
      }
    });
    same(all.toString(), covered.toString(), "revisions of the value runs of key " + key);
  }

  private void scanned(final long key, final int revision, final DataRecord record) {
    final Rec rec = byKey.get(revision).get(key);
    final String what = "history scan of key " + key + " at revision " + revision;
    if (rec == null) {
      throw new Wrong(what + ": the node does not exist there");
    }
    same(key, record.getNodeKey(), what + ": key");
    if (rec.value() != null && record instanceof ValueNode node) {
      same(rec.value(), node.getValue(), what + ": value");
    } else if (rec.value() instanceof Number number && record instanceof NumericValueNode node) {
      if (!Model.sameValue(number, node.getValue())) {
        throw new Wrong(what + ": expected " + number + ", found " + node.getValue());
      }
    } else if (rec.value() instanceof Boolean bool && record instanceof BooleanValueNode node) {
      same(bool, node.getValue(), what + ": value");
    }
  }

  /** JAPI-306: the operations applied to {@code one} give {@code other}. */
  void diff(final int one, final int other) {
    if (one == other || SKIP.contains("diffs")) {
      return;
    }
    final String where = "diff of " + one + " and " + other;
    final String text = new BasicJsonDiff("db").generateDiff((JsonResourceSession) session, one, other);
    final JsonArray operations = JsonParser.parseString(text).getAsJsonObject().getAsJsonArray("diffs");
    new Patch(model.revisions.get(one).records(), model.revisions.get(other).records(), where).apply(operations);
    comparedDiffs++;
  }

  /** JAPI-306 clause 4: what a commit wrote down about itself leads from the revision before to its own. */
  private void recorded(final int old) {
    final Path file = settings.getResource()
                              .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                              .resolve("diffFromRev" + old + "toRev" + (old + 1) + ".json");
    if (SKIP.contains("recorded") || !Files.exists(file)) {
      return;
    }
    if (Scenario.AVOID && settings.hashType == HashType.NONE && !settings.areDeweyIDsStored
        && model.revisions.get(old).records().length == 0) {
      return; // finding 10: this may have been a bulk import
    }
    final JsonArray operations;
    try {
      final JsonArray log = JsonDiffSidecar.read(file, settings.getName(), settings.getIncarnationId(), old, old + 1,
          settings.areDeweyIDsStored).getAsJsonArray("diffs");
      final JsonDiffSerializer net =
          new JsonDiffSerializer("db", (JsonResourceSession) session, old, old + 1, List.of());
      operations = settings.areDeweyIDsStored && random.nextBoolean()
          ? net.netOperations(log, 0, Integer.MAX_VALUE, true)
          : net.netOperations(log);
    } catch (final IOException | RuntimeException e) {
      // The file is a cache (FMT-218): who cannot use it computes the diff.
      refusedRecords++;
      if (Boolean.getBoolean("loss.refusals")) {
        System.out.println("refused " + file.getFileName() + ": " + e);
      }
      diff(old, old + 1);
      return;
    }
    new Patch(model.revisions.get(old).records(), model.revisions.get(old + 1).records(),
        "recorded diff of " + old + " and " + (old + 1)).apply(operations);
    comparedRecordedDiffs++;
  }
}
