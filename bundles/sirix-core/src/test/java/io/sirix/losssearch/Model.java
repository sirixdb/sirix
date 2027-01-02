/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The reference model of the loss search: a document as a plain tree, and one immutable list of
 * records per committed revision. Written from the specification (TXN, VER, FMT, JAPI-306), never
 * from a page. The only thing it takes from the store is the node key a new node was given.
 */
final class Model {

  static final int OBJECT = 0;
  static final int ARRAY = 1;
  static final int STRING = 2;
  static final int NUMBER = 3;
  static final int BOOLEAN = 4;
  static final int NULL = 5;
  static final int ELEMENT = 6;
  static final int TEXT = 7;
  static final int COMMENT = 8;
  static final int PI = 9;
  static final int ATTRIBUTE = 10;
  static final int NAMESPACE = 11;
  static final int DOCUMENT = 12;

  /** A node of the document that is being written. */
  static final class Node {
    final int kind;
    long key = -1;
    String name;
    Object value;
    Node parent;
    final List<Node> children;
    /** Namespaces first, then attributes, each in stored order; only elements have them. */
    List<Node> extras = List.of();
    int lastModified;
    int previous = -1;
    /** The revision whose commit wrote the name and value shown here. */
    int written;
    /** The specification does not say whether a write of an equal value stamps a record. */
    boolean vague;

    Node(final int kind, final String name, final Object value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
      children = kind <= ARRAY || kind == ELEMENT || kind == DOCUMENT
          ? new ArrayList<>()
          : List.of();
      if (kind == ELEMENT) {
        extras = new ArrayList<>(2);
      }
    }

    boolean container() {
      return kind <= ARRAY || kind == ELEMENT || kind == DOCUMENT;
    }

    int index() {
      return parent.children.indexOf(this);
    }

    Node left() {
      final int at = index();
      return at > 0
          ? parent.children.get(at - 1)
          : null;
    }

    Node right() {
      final int at = index();
      return at + 1 < parent.children.size()
          ? parent.children.get(at + 1)
          : null;
    }

    boolean within(final Node other) {
      for (Node at = this; at != null; at = at.parent) {
        if (at == other) {
          return true;
        }
      }
      return false;
    }

    /** VER-206: the first change of a surviving record in a revision moves its pair on. */
    void stamp(final int revision) {
      if (kind != DOCUMENT && lastModified != revision) {
        previous = lastModified;
        lastModified = revision;
      }
    }

    void created(final int revision) {
      lastModified = revision;
      previous = -1;
      written = revision;
    }

    void wrote(final int revision) {
      stamp(revision);
      written = revision;
    }

    Node copy() {
      final Node copy = new Node(kind, name, value);
      for (final Node extra : extras) {
        final Node e = extra.copy();
        e.parent = copy;
        copy.extras.add(e);
      }
      for (final Node child : children) {
        final Node c = child.copy();
        c.parent = copy;
        copy.children.add(c);
      }
      return copy;
    }

    /** This node and everything below it, in document order, extras of an element first. */
    void collect(final List<Node> into, final boolean withExtras) {
      into.add(this);
      if (withExtras) {
        into.addAll(extras);
      }
      for (final Node child : children) {
        child.collect(into, withExtras);
      }
    }
  }

  /** One record of one committed revision. */
  record Rec(long key, int kind, String name, Object value, long parent, long left, long right, long first, long last,
      long childCount, long descendants, int lastModified, int previous, int written, boolean vague) {
    Node node() {
      final Node node = new Node(kind, name, value);
      node.key = key;
      node.lastModified = lastModified;
      node.previous = previous;
      node.written = written;
      node.vague = vague;
      return node;
    }
  }

  /** An index the history declared. */
  record Index(String type, int id, String content, List<String> paths) {
  }

  /** A committed revision: its records in document order and what was declared and said about it. */
  record Revision(int number, Rec[] records, List<Index> indexes, String message, boolean revert) {
  }

  Node document = new Node(DOCUMENT, null, null);
  List<Index> indexes = new ArrayList<>();
  /** Position {@code n} holds revision {@code n}; revision 0 is the empty bootstrap. */
  final List<Revision> revisions = new ArrayList<>();
  private Map<Long, Rec> newest = new HashMap<>();

  Model() {
    document.key = 0;
    revisions.add(new Revision(0, new Rec[0], List.of(), null, false));
  }

  /** The committed revisions as they are now, for a reader in another thread. */
  Model committed() {
    final Model copy = new Model();
    copy.revisions.clear();
    copy.revisions.addAll(revisions);
    return copy;
  }

  int head() {
    return revisions.size() - 1;
  }

  /** The records of the tree as it is now; a record equal to the one of the last revision is shared. */
  Rec[] records() {
    final List<Rec> records = new ArrayList<>(Math.max(16, newest.size() + 16));
    for (int i = 0; i < document.children.size(); i++) {
      flatten(document, i, records);
    }
    return records.toArray(new Rec[0]);
  }

  private long flatten(final Node parent, final int at, final List<Rec> records) {
    final Node node = parent.children.get(at);
    final int place = records.size();
    records.add(null);
    for (final Node extra : node.extras) {
      records.add(share(new Rec(extra.key, extra.kind, extra.name, extra.value, node.key, -1, -1, -1, -1, 0, 0,
          extra.lastModified, extra.previous, extra.written, extra.vague)));
    }
    long descendants = 0;
    final int children = node.children.size();
    for (int i = 0; i < children; i++) {
      descendants += 1 + flatten(node, i, records);
    }
    records.set(place,
        share(new Rec(node.key, node.kind, node.name, node.value, parent.key, at == 0
            ? -1
            : parent.children.get(at - 1).key, at + 1 == parent.children.size()
                ? -1
                : parent.children.get(at + 1).key, children == 0
                    ? -1
                    : node.children.getFirst().key, children == 0
                        ? -1
                        : node.children.getLast().key, children, descendants, node.lastModified, node.previous,
            node.written, node.vague)));
    return descendants;
  }

  private Rec share(final Rec rec) {
    final Rec old = newest.get(rec.key);
    return rec.equals(old)
        ? old
        : rec;
  }

  Revision commit(final String message, final boolean revert) {
    return add(new Revision(revisions.size(), records(), List.copyOf(indexes), message, revert));
  }

  Revision add(final Revision revision) {
    if (revision.number() != revisions.size()) {
      throw new IllegalStateException("model revision " + revision.number() + " after " + head());
    }
    revisions.add(revision);
    remember(revision);
    return revision;
  }

  private void remember(final Revision revision) {
    final Map<Long, Rec> next = HashMap.newHashMap(revision.records().length);
    for (final Rec rec : revision.records()) {
      next.put(rec.key(), rec);
    }
    newest = next;
  }

  /** Makes the tree the one of a committed revision: a rollback, a revert or a restart. */
  void restore(final int revision) {
    final Revision from = revisions.get(revision);
    document = new Node(DOCUMENT, null, null);
    document.key = 0;
    final Map<Long, Node> nodes = HashMap.newHashMap(from.records().length);
    nodes.put(0L, document);
    for (final Rec rec : from.records()) {
      final Node node = rec.node();
      node.parent = nodes.get(rec.parent());
      (node.kind == ATTRIBUTE || node.kind == NAMESPACE
          ? node.parent.extras
          : node.parent.children).add(node);
      nodes.put(rec.key(), node);
    }
    indexes = new ArrayList<>(from.indexes());
  }

  void truncate(final int revision) {
    revisions.subList(revision + 1, revisions.size()).clear();
    remember(revisions.get(revision));
    restore(revision);
  }

  // -------------------------------------------------------------------------- the file of a model

  /** Writes revisions so that another process can compare; records shared with the last one are short. */
  static final class Out {
    private final DataOutputStream out;
    private Map<Rec, Integer> known = new HashMap<>();
    private int next;

    Out(final DataOutputStream out) {
      this.out = out;
    }

    /** Announces a revision; it counts once {@link #acknowledge} follows. */
    void announce(final Revision revision) throws IOException {
      out.writeByte('S');
      out.writeInt(revision.number());
      out.writeBoolean(revision.revert());
      text(revision.message());
      out.writeInt(revision.indexes().size());
      for (final Index index : revision.indexes()) {
        text(index.type());
        out.writeInt(index.id());
        text(index.content());
        out.writeInt(index.paths().size());
        for (final String path : index.paths()) {
          text(path);
        }
      }
      out.writeInt(revision.records().length);
      final Map<Rec, Integer> now = HashMap.newHashMap(revision.records().length);
      for (final Rec rec : revision.records()) {
        Integer number = known.get(rec);
        if (number == null) {
          number = next++;
          out.writeInt(-1);
          write(rec);
        } else {
          out.writeInt(number);
        }
        now.put(rec, number);
      }
      known.putAll(now);
      out.writeByte('E');
      out.flush();
    }

    void acknowledge(final int revision) throws IOException {
      out.writeByte('A');
      out.writeInt(revision);
      out.flush();
    }

    void close() throws IOException {
      out.close();
    }

    /** Says that a truncation begins; until {@link #truncated} either end is right. */
    void truncating(final int revision) throws IOException {
      out.writeByte('U');
      out.writeInt(revision);
      out.flush();
    }

    void truncated(final int revision) throws IOException {
      out.writeByte('T');
      out.writeInt(revision);
      out.flush();
    }

    private void text(final String text) throws IOException {
      if (text == null) {
        out.writeInt(-1);
      } else {
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
      }
    }

    private void write(final Rec rec) throws IOException {
      out.writeLong(rec.key);
      out.writeByte(rec.kind);
      text(rec.name);
      text(rec.value == null
          ? null
          : rec.value.toString());
      out.writeByte(rec.value instanceof Number number
          ? numberClass(number)
          : 0);
      for (final long link : new long[] {rec.parent, rec.left, rec.right, rec.first, rec.last, rec.childCount,
          rec.descendants}) {
        out.writeLong(link);
      }
      out.writeInt(rec.lastModified);
      out.writeInt(rec.previous);
      out.writeInt(rec.written);
      out.writeBoolean(rec.vague);
    }
  }

  static int numberClass(final Number number) {
    return switch (number) {
      case Integer _ -> 1;
      case Long _ -> 2;
      case BigInteger _ -> 3;
      case BigDecimal _ -> 4;
      case Double _ -> 5;
      default -> throw new IllegalArgumentException(number.getClass().toString());
    };
  }

  /** What a file of a model says. */
  static final class In {
    final Model model = new Model();
    /** The newest revision whose commit returned. */
    int acknowledged;
    /** Revisions whose commit was called and did not return, or returned before the revision was on the disk. */
    final ArrayDeque<Revision> pending = new ArrayDeque<>();
    /** The target of a truncation that did not return, or -1. */
    int truncating = -1;

    private final DataInputStream in;
    private final List<Rec> known = new ArrayList<>();

    In(final DataInputStream in) {
      this.in = in;
    }

    In read() {
      try {
        for (int mark = in.read(); mark >= 0; mark = in.read()) {
          switch (mark) {
            case 'S' -> pending.add(revision());
            case 'A' -> {
              acknowledged = in.readInt();
              while (!pending.isEmpty() && pending.getFirst().number() <= acknowledged) {
                model.add(pending.removeFirst());
              }
            }
            case 'U' -> truncating = in.readInt();
            case 'T' -> {
              truncating = -1;
              acknowledged = in.readInt();
              model.truncate(acknowledged);
            }
            default -> throw new IllegalStateException("mark " + mark);
          }
        }
      } catch (final IOException e) {
        // The writer was killed while it wrote this file: what came before is complete.
      }
      return this;
    }

    private Revision revision() throws IOException {
      final int number = in.readInt();
      final boolean revert = in.readBoolean();
      final String message = text();
      final List<Index> indexes = new ArrayList<>();
      for (int i = in.readInt(); i > 0; i--) {
        final String type = text();
        final int id = in.readInt();
        final String content = text();
        final List<String> paths = new ArrayList<>();
        for (int p = in.readInt(); p > 0; p--) {
          paths.add(text());
        }
        indexes.add(new Index(type, id, content, paths));
      }
      final Rec[] records = new Rec[in.readInt()];
      for (int i = 0; i < records.length; i++) {
        final int reference = in.readInt();
        if (reference < 0) {
          records[i] = rec();
          known.add(records[i]);
        } else {
          records[i] = known.get(reference);
        }
      }
      if (in.readByte() != 'E') {
        throw new IllegalStateException("torn revision");
      }
      return new Revision(number, records, indexes, message, revert);
    }

    private String text() throws IOException {
      final int length = in.readInt();
      return length < 0
          ? null
          : new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    private Rec rec() throws IOException {
      final long key = in.readLong();
      final int kind = in.readByte();
      final String name = text();
      final String text = text();
      final int number = in.readByte();
      final Object value = switch (number) {
        case 1 -> Integer.valueOf(text);
        case 2 -> Long.valueOf(text);
        case 3 -> new BigInteger(text);
        case 4 -> new BigDecimal(text);
        case 5 -> Double.valueOf(text);
        default -> kind == BOOLEAN
            ? (Object) Boolean.valueOf(text)
            : text;
      };
      final long[] links = new long[7];
      for (int i = 0; i < links.length; i++) {
        links[i] = in.readLong();
      }
      return new Rec(key, kind, name, value, links[0], links[1], links[2], links[3], links[4], links[5], links[6],
          in.readInt(), in.readInt(), in.readInt(), in.readBoolean());
    }
  }

  // ---------------------------------------------------------------------- what follows from records

  /** VER-207: the revisions up to {@code last} in which the node changed. */
  int[] history(final long key, final int last, final List<Map<Long, Rec>> byKey) {
    final List<Integer> changed = new ArrayList<>();
    Rec before = null;
    for (int revision = 1; revision <= last; revision++) {
      final Rec now = byKey.get(revision).get(key);
      if (now == null != (before == null) || now != null && before != null && now.written() != before.written()) {
        changed.add(revision);
      }
      before = now;
    }
    return changed.stream().mapToInt(Integer::intValue).toArray();
  }

  static boolean sameValue(final Object one, final Object other) {
    if (one instanceof Number && other instanceof Number) {
      return new BigDecimal(one.toString()).compareTo(new BigDecimal(other.toString())) == 0;
    }
    return Objects.equals(one, other);
  }

  static String brief(final Object value) {
    final String text = String.valueOf(value);
    return text.length() > 60
        ? text.substring(0, 40) + "...[" + text.length() + " chars, hash " + text.hashCode() + "]"
        : text;
  }

  static String brief(final Rec rec) {
    return rec == null
        ? "none"
        : "key " + rec.key + " kind " + rec.kind + " name " + brief(rec.name) + " value " + brief(rec.value)
            + " links " + Arrays.toString(new long[] {rec.parent, rec.left, rec.right, rec.first, rec.last}) + " counts "
            + rec.childCount + '/' + rec.descendants + " stamps " + rec.lastModified + '/' + rec.previous + " written "
            + rec.written;
  }
}
