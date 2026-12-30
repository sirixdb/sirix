package io.sirix.service.json.serialize;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.Objects;

import static io.sirix.service.json.serialize.DiffReadTree.CHILD_COUNT;
import static io.sirix.service.json.serialize.DiffReadTree.DELETED;
import static io.sirix.service.json.serialize.DiffReadTree.GHOST;
import static io.sirix.service.json.serialize.DiffReadTree.INHERITED;
import static io.sirix.service.json.serialize.DiffReadTree.INSERTED;
import static io.sirix.service.json.serialize.DiffReadTree.KEY;
import static io.sirix.service.json.serialize.DiffReadTree.OLD_CHILD_COUNT;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACED_NEW;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACED_OLD;
import static io.sirix.service.json.serialize.DiffReadTree.REPLACEMENT;
import static io.sirix.service.json.serialize.DiffReadTree.RETAINED;
import static io.sirix.service.json.serialize.DiffReadTree.UPDATED;

/**
 * Diff-annotated metadata read (REST-301..309) and its diff-tree form (REST-312). The caller owns
 * both immutable read transactions; an output is written only after classification and grouping
 * have succeeded. An instance writes one of the two forms, once.
 */
public final class DiffReadSerializer {
  private static final String[] CHANGE_NAMES =
      {"unchanged", "inserted", "deleted", "replaced-old", "replaced-new", "updated"};
  private static final String[] KIND_NAMES = {"node", "unchanged-run", "group"};

  private final JsonNodeReadOnlyTrx oldReader;
  private final JsonNodeReadOnlyTrx newReader;
  private final DiffReadWork work;
  private final String database;
  private final String resource;
  private final long first;
  private final long last;
  private final boolean firstOld;
  private final boolean lastOld;
  private final boolean hashed;
  private final DiffReadTree tree;
  private final DiffReadDisplay display;
  private final DiffReadJsonWriter writer;
  private final DiffReadValues values = new DiffReadValues();

  public DiffReadSerializer(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final String database, final String resource, final long nodeId, final boolean oldSide, final long first,
      final boolean firstOld, final long last, final boolean lastOld, final long maxLevel, final int budget,
      final int runMin, final boolean pretty, final OutputStream output, final DiffReadWork work) {
    this(oldReader, newReader, database, resource, nodeId, oldSide, first, firstOld, last, lastOld, maxLevel, budget,
        runMin, pretty, output, work, null);
  }

  public DiffReadSerializer(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final String database, final String resource, final long nodeId, final boolean oldSide, final long first,
      final boolean firstOld, final long last, final boolean lastOld, final long maxLevel, final int budget,
      final int runMin, final boolean pretty, final OutputStream output, final DiffReadWork work,
      final DiffReadCandidates candidates) {
    this.oldReader = Objects.requireNonNull(oldReader);
    this.newReader = Objects.requireNonNull(newReader);
    this.database = Objects.requireNonNull(database);
    this.resource = Objects.requireNonNull(resource);
    if (oldReader.getRevisionNumber() >= newReader.getRevisionNumber()) {
      throw new IllegalArgumentException("old revision must precede the new revision");
    }
    if (nodeId < 0 || (first < 0) != (last < 0) || maxLevel < 1 || budget < 4 || runMin < 0) {
      throw new IllegalArgumentException("Invalid diff scope or budget");
    }
    if (first == 0 || last == 0) {
      // The document node is never a child, so this bound is malformed without reading a record
      // (REST-301).
      throw new IllegalArgumentException("Invalid startNodeKey/startNodeSide or lastChildKey/lastChildSide range");
    }
    this.first = first;
    this.last = last;
    this.firstOld = firstOld;
    this.lastOld = lastOld;
    this.work = Objects.requireNonNull(work);
    final ResourceConfiguration config = newReader.getResourceSession().getResourceConfig();
    hashed = config.hashType != HashType.NONE;
    final boolean withCounts = countsAvailable(config);
    DiffReadCandidates affected = candidates;
    if (affected == null) {
      work.comparison();
      affected = DiffReadPageCandidates.tryBuild(oldReader, newReader, work, nodeId == 0 && first < 0);
    }
    if (affected != null) {
      affected.resolve(oldReader, newReader, work);
    }
    tree = new DiffReadTree(oldReader, newReader, work, affected, maxLevel, runMin, withCounts);
    tree.build(nodeId, oldSide, first, firstOld, last, lastOld);
    display = new DiffReadDisplay(tree, maxLevel, budget, runMin);
    writer = new DiffReadJsonWriter(Objects.requireNonNull(output), pretty);
  }

  private static boolean countsAvailable(final ResourceConfiguration config) {
    // Exact sizes come from stored descendant counts, which a resource keeps independently of its
    // hash kind (CONF-110, REST-304).
    return config.hasDescendantCounts();
  }

  /** Write the scope root's record with the {@code diff} member of REST-301. */
  public void serialize() {
    try {
      writeRecord(0, true);
      writer.flush();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Write the diff tree of REST-312: the same records inside the {@code sirix-diff-tree} object. */
  public void serializeTree() {
    try {
      writer.object();
      writer.field("format", "sirix-diff-tree");
      revisions();
      writer.name("root");
      writeRecord(0, false);
      totals();
      writer.endObject();
      writer.flush();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @SuppressWarnings("java:S3776") // runs for each row of the answer; splitting it would add calls
  private void writeRecord(final int row, final boolean annotated) throws IOException {
    final int type = display.type(row);
    writer.object();
    if (type != DiffReadDisplay.NODE) {
      writer.name("metadata");
      writer.object();
      common(row, type, DiffReadTree.UNCHANGED, tree.withCounts);
      if (type == DiffReadDisplay.RUN) {
        writer.field("runLength", display.get(row, DiffReadDisplay.LENGTH));
        writer.field("runFirstKey", display.get(row, DiffReadDisplay.FIRST));
        writer.field("runFirstSide", "new");
        writer.field("runLastKey", display.get(row, DiffReadDisplay.LAST));
        writer.field("runLastSide", "new");
      } else {
        writer.field("groupedChanges", display.changes(row));
        writer.field("groupFirst", display.get(row, DiffReadDisplay.FIRST));
        writer.field("groupFirstSide", side(display.get(row, DiffReadDisplay.FIRST_OLD) != 0));
        writer.field("groupLast", display.get(row, DiffReadDisplay.LAST));
        writer.field("groupLastSide", side(display.get(row, DiffReadDisplay.LAST_OLD) != 0));
      }
      writer.field("size", display.get(row, DiffReadDisplay.SIZE));
      writer.endObject();
      writer.endObject();
      return;
    }

    final int source = (int) display.get(row, DiffReadDisplay.SOURCE);
    final long key = tree.get(source, KEY);
    final NodeKind kind = tree.kind(source);
    final byte change = tree.change(source);
    final boolean ghost = tree.get(source, GHOST) != 0;
    final boolean retained = tree.get(source, RETAINED) != 0;
    final boolean contextRoot = row == 0 && first >= 0;
    final boolean container = DiffReadTree.container(kind);
    final JsonNodeReadOnlyTrx reader = ghost
        ? oldReader
        : newReader;
    position(reader, key);
    if (kind.isFusedAnyNamed()) {
      writer.name("key");
      writer.string(reader.getNameBytes());
    }

    writer.name("metadata");
    writer.object();
    writer.field("nodeKey", key);
    final long hash = reader.getHash();
    if (hash != 0) {
      writer.name("hash");
      writer.hash(hash);
    }
    writer.field("type", kind.name());
    if (key != 0) {
      writer.field(JsonLiterals.LAST_MODIFIED_REVISION, reader.getLastModifiedRevisionNumber());
      writer.field(JsonLiterals.PREVIOUS_REVISION, reader.getPreviousRevisionNumber());
    }
    if (container) {
      if (tree.withCounts) {
        writer.field("descendantCount", reader.getDescendantCount());
      }
      writer.field("childCount", childCount(reader, key, tree.get(source, CHILD_COUNT)));
    }
    common(row, type, change, tree.withCounts || !container);
    if (!ghost || contextRoot) {
      writer.field("size", display.get(row, DiffReadDisplay.SIZE));
    }
    if (ghost || retained || contextRoot) {
      writer.field("oldSize", display.get(row, DiffReadDisplay.OLD_SIZE));
    }
    if (retained && container) {
      writer.field("oldChildCount", childCount(oldReader, key, tree.get(source, OLD_CHILD_COUNT)));
    }
    if (display.get(row, DiffReadDisplay.COLLAPSED) != 0 && display.changes(row) > 0) {
      writer.field("groupedChanges", display.changes(row));
    }
    if (!contextRoot) {
      oldSide(source, change, kind, key);
    }
    writer.endObject();
    writer.name("value");

    if (container) {
      // Metadata-mode objects serialize nonempty children as an ordered
      // array of member records; a collapsed or empty object stays {}.
      final boolean object = kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
      if (object && display.end(row) == row + 1) {
        writer.object();
        writer.endObject();
      } else {
        writer.array();
        for (int child = row + 1; child < display.end(row); child = display.end(child)) {
          writeRecord(child, false);
        }
        writer.endArray();
      }
    } else {
      // The old-side fields may have repositioned the reader. A ghost's
      // value is its own old value, so only a new record needs its cursor
      // kept on the new side.
      value(reader, kind);
    }
    if (annotated) {
      writer.name("diff");
      writer.object();
      revisions();
      totals();
      writer.field("hashed", hashed);
      writer.endObject();
    }
    writer.endObject();
  }

  private void common(final int row, final int type, final byte change, final boolean exact) throws IOException {
    writer.field("kind", KIND_NAMES[type]);
    writer.field("change", CHANGE_NAMES[change]);
    writer.field("changes", display.changes(row));
    writer.name("changeCounts");
    counts(display.get(row, DiffReadDisplay.COUNT_INSERTED), display.get(row, DiffReadDisplay.COUNT_UPDATED),
        display.get(row, DiffReadDisplay.COUNT_DELETED), display.get(row, DiffReadDisplay.COUNT_REPLACED));
    writer.field("mods", display.get(row, DiffReadDisplay.MODS));
    writer.field("descs", display.get(row, DiffReadDisplay.DESCS));
    writer.field("exact", exact);
    writer.field("collapsed", display.get(row, DiffReadDisplay.COLLAPSED) != 0);
  }

  private void oldSide(final int source, final byte change, final NodeKind kind, final long key) throws IOException {
    switch (change) {
      case UPDATED -> {
        position(oldReader, key);
        final NodeKind updatedOldKind = oldReader.getKind();
        writer.field("oldType", updatedOldKind.name());
        if (updatedOldKind.isFusedAnyNamed()) {
          writer.name("oldName");
          writer.string(oldReader.getNameBytes());
        }
        if (!DiffReadTree.container(updatedOldKind)) {
          writer.name("oldValue");
          value(oldReader, updatedOldKind);
        }
      }
      case DELETED, REPLACED_OLD -> {
        if (change == REPLACED_OLD) {
          writer.field("replacedBy", tree.get(source, REPLACEMENT));
        }
        writer.field("oldParentKey", oldReader.getParentKey());
        if (oldReader.hasLeftSibling()) {
          writer.field("oldLeftSiblingKey", oldReader.getLeftSiblingKey());
        }
        if (!DiffReadTree.container(kind)) {
          writer.name("oldValue");
          value(oldReader, kind);
        }
      }
      case REPLACED_NEW -> {
        final long pair = tree.get(source, REPLACEMENT);
        writer.field("replaces", pair);
        position(oldReader, pair);
        final NodeKind oldKind = oldReader.getKind();
        writer.field("oldType", oldKind.name());
        if (!DiffReadTree.container(oldKind)) {
          writer.name("oldValue");
          value(oldReader, oldKind);
        }
      }
      default -> {
      }
    }
  }

  private void value(final JsonNodeReadOnlyTrx reader, final NodeKind kind) throws IOException {
    switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> writer.string(reader.getValueBytes());
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> values.number(reader, writer);
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> writer.literal(reader.getBooleanValue()
          ? "true"
          : "false");
      case NULL_VALUE, OBJECT_NAMED_NULL, JSON_DOCUMENT -> writer.literal("null");
      default -> throw new IllegalStateException("Unexpected primitive " + kind);
    }
  }

  /** The members both envelopes begin with: the version, the names and the compared revisions. */
  private void revisions() throws IOException {
    writer.field("version", 1);
    writer.field("database", database);
    writer.field("resource", resource);
    writer.field("old-revision", oldReader.getRevisionNumber());
    writer.field("new-revision", newReader.getRevisionNumber());
  }

  /** The members both envelopes share after them: the child range and the totals of the scope. */
  private void totals() throws IOException {
    final int source = (int) display.get(0, DiffReadDisplay.SOURCE);
    long inserted = display.get(0, DiffReadDisplay.COUNT_INSERTED);
    long updated = display.get(0, DiffReadDisplay.COUNT_UPDATED);
    long deleted = display.get(0, DiffReadDisplay.COUNT_DELETED);
    long replaced = display.get(0, DiffReadDisplay.COUNT_REPLACED);
    if (first < 0 && tree.get(source, INHERITED) == 0) {
      switch (tree.change(source)) {
        case INSERTED -> inserted++;
        case UPDATED -> updated++;
        case DELETED -> deleted++;
        case REPLACED_OLD, REPLACED_NEW -> replaced++;
        default -> {
        }
      }
    }
    if (first >= 0) {
      writer.name("childRange");
      writer.object();
      writer.field("firstChildKey", first);
      writer.field("firstChildSide", side(firstOld));
      writer.field("lastChildKey", last);
      writer.field("lastChildSide", side(lastOld));
      writer.endObject();
    }
    writer.field("totalChanges", inserted + updated + deleted + replaced);
    writer.name("totalChangeCounts");
    counts(inserted, updated, deleted, replaced);
    writer.field("grouped", display.grouped);
  }

  private static String side(final boolean old) {
    return old
        ? "old"
        : "new";
  }

  private void counts(final long inserted, final long updated, final long deleted, final long replaced)
      throws IOException {
    writer.object();
    writer.field("inserted", inserted);
    writer.field("updated", updated);
    writer.field("deleted", deleted);
    writer.field("replaced", replaced);
    writer.endObject();
  }

  private long childCount(final JsonNodeReadOnlyTrx reader, final long parent, final long stored) {
    if (stored >= 0) {
      return stored;
    }
    if (reader.getNodeKey() != parent) {
      position(reader, parent, DiffReadWork.Purpose.CHILD_COUNT_RECOVERY);
    }
    long count = 0;
    long child = reader.getFirstChildKey();
    while (child >= 0) {
      position(reader, child, DiffReadWork.Purpose.CHILD_COUNT_RECOVERY);
      count++;
      child = reader.getRightSiblingKey();
    }
    position(reader, parent, DiffReadWork.Purpose.CHILD_COUNT_RECOVERY);
    return count;
  }

  private void position(final JsonNodeReadOnlyTrx reader, final long key) {
    position(reader, key, DiffReadWork.Purpose.SERIALIZATION);
  }

  private void position(final JsonNodeReadOnlyTrx reader, final long key, final DiffReadWork.Purpose purpose) {
    work.position(key, purpose, reader);
    if (!reader.moveTo(key)) {
      throw new IllegalStateException("Missing planned record " + key);
    }
  }
}
