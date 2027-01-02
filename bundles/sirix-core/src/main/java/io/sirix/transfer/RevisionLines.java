package io.sirix.transfer;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.index.IndexDef;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.replay.JsonReplayPathRecord;
import io.sirix.service.json.replay.JsonReplayRecord;
import io.sirix.service.json.replay.JsonRevisionStream;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** The lines of one revision in an export, read as the changes they describe (FMT-701). */
final class RevisionLines implements JsonRevisionStream {

  private final ImportLines lines;
  private final int revision;
  private final boolean withHashes;
  private final boolean withDeweyIDs;
  private final ImportedCommit commit;
  private final long maxNodeKey;
  private final long maxPathKey;
  private final @Nullable List<IndexDef> definitions;

  private long pathKey = -1;
  private long nodeKey = -1;
  private long historyKey = -1;
  private long keptNameKey = Long.MIN_VALUE;

  private long key;
  private @Nullable JsonReplayPathRecord path;
  private @Nullable JsonReplayRecord node;
  private int keptRevisions;
  private int[] addedRevisions = new int[0];
  private @Nullable String keptName;

  /**
   * Reads the first lines of a revision.
   *
   * @param lines the export, at a {@code revision} line
   * @param expected the number the revision must have
   * @param config the settings of the resource
   */
  RevisionLines(final ImportLines lines, final int expected, final ResourceConfiguration config) throws IOException {
    this.lines = lines;
    revision = expected;
    withHashes = config.hashType != HashType.NONE;
    withDeweyIDs = config.areDeweyIDsStored;
    if (lines.integer() != expected) {
      throw lines.refuse("Expected revision " + expected, null);
    }
    lines.required("committed");
    final Instant committed = instant();
    final User author = lines.member("author")
        ? author()
        : null;
    final String message = lines.member("message")
        ? lines.string()
        : null;
    final boolean reverted = lines.member("reverted");
    if (reverted && !lines.bool()) {
      throw lines.refuse("Member \"reverted\" is written only when it is true", null);
    }
    commit = new ImportedCommit(committed, author, message, reverted);
    maxNodeKey = lines.required("maxNodeKey", 0);
    maxPathKey = config.withPathSummary
        ? lines.required("maxPathKey", 0)
        : -1;
    lines.endLine();
    lines.next();
    if ("indexes".equals(lines.kind())) {
      definitions = ExportedIndexes.read(lines);
      lines.endLine();
      lines.next();
    } else {
      definitions = null;
    }
  }

  private Instant instant() {
    final String text = lines.string();
    try {
      final Instant instant = Instant.parse(text);
      if (instant.toString().equals(text) && instant.getNano() % 1000 == 0) {
        return instant;
      }
    } catch (final DateTimeException e) {
      throw lines.refuse("The commit timestamp " + text + " is no instant", e);
    }
    throw lines.refuse("The commit timestamp " + text + " is no instant in microseconds", null);
  }

  private User author() {
    lines.beginObject();
    lines.required("name");
    final String name = lines.string();
    lines.required("id");
    final String id = lines.string();
    lines.endObject();
    try {
      final UUID uuid = UUID.fromString(id);
      if (uuid.toString().equals(id)) {
        return new User(name, uuid);
      }
    } catch (final IllegalArgumentException e) {
      throw lines.refuse("The id of the author is no UUID", e);
    }
    throw lines.refuse("The id of the author is no UUID", null);
  }

  @Override
  public int revision() {
    return revision;
  }

  @Override
  public ImportedCommit commit() {
    return commit;
  }

  @Override
  public long maxNodeKey() {
    return maxNodeKey;
  }

  @Override
  public long maxPathKey() {
    return maxPathKey;
  }

  @Override
  public @Nullable List<IndexDef> definitions() {
    return definitions;
  }

  @Override
  public long key() {
    return key;
  }

  @Override
  public @Nullable JsonReplayPathRecord path() {
    return path;
  }

  @Override
  public @Nullable JsonReplayRecord node() {
    return node;
  }

  @Override
  public int keptRevisions() {
    return keptRevisions;
  }

  @Override
  public int[] addedRevisions() {
    return addedRevisions;
  }

  @Override
  public boolean nextPath() {
    final boolean present = "path".equals(lines.kind());
    if (!present && !"removedPath".equals(lines.kind())) {
      return false;
    }
    pathKey = keyAfter(pathKey);
    path = present
        ? readPath(key)
        : null;
    advance();
    return true;
  }

  @Override
  public boolean nextNode() {
    final boolean present = "node".equals(lines.kind());
    if (!present && !"removed".equals(lines.kind())) {
      return false;
    }
    nodeKey = keyAfter(nodeKey);
    if (key > maxNodeKey) {
      throw lines.refuse("Node " + key + " is behind the highest node key of the revision", null);
    }
    node = present
        ? readNode(key)
        : null;
    advance();
    return true;
  }

  @Override
  public boolean nextHistory() {
    final boolean present = "history".equals(lines.kind());
    if (!present && !"removedHistory".equals(lines.kind())) {
      return false;
    }
    historyKey = keyAfter(historyKey);
    if (present) {
      keptRevisions = lines.requiredInt("keep", 0);
      lines.required("add");
      final var added = new IntArrayList();
      lines.beginArray();
      while (lines.element()) {
        final long value = lines.integer();
        if (value < 1 || value > revision) {
          throw lines.refuse("The history names revision " + value, null);
        }
        added.add((int) value);
      }
      addedRevisions = added.toIntArray();
    } else {
      keptRevisions = -1;
    }
    advance();
    return true;
  }

  @Override
  public boolean nextKeptName() {
    final boolean present = "keptName".equals(lines.kind());
    if (!present && !"releasedName".equals(lines.kind())) {
      return false;
    }
    keptNameKey = keyAfter(keptNameKey);
    if (key != (int) key) {
      throw lines.refuse("The name key " + key + " has more than 32 bits", null);
    }
    if (present) {
      lines.required("name");
      keptName = lines.string();
    } else {
      keptName = null;
    }
    advance();
    return true;
  }

  @Override
  public @Nullable String keptName() {
    return keptName;
  }

  private long keyAfter(final long previous) {
    key = lines.integer();
    if (key <= previous) {
      throw lines.refuse("Key " + key + " does not follow the key " + previous + " before it", null);
    }
    return key;
  }

  private void advance() {
    lines.endLine();
    try {
      lines.next();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private JsonReplayPathRecord readPath(final long pathNodeKey) {
    lines.required("kind");
    final String kindName = lines.string();
    final NodeKind kind = NodeKinds.pathKind(kindName);
    if (kind == null) {
      throw lines.refuse("Unknown kind of path " + kindName, null);
    }
    final String name = lines.member("name")
        ? lines.string()
        : null;
    final int nameKey = name == null
        ? -1
        : nameKey();
    final long parent = lines.optional("parent", -1);
    final long left = lines.optional("left", -1);
    final long right = lines.optional("right", -1);
    final long firstChild = lines.optional("first", -1);
    final long lastChild = lines.optional("last", -1);
    final long children = lines.optional("children", 0);
    final long descendants = lines.optional("descendants", 0);
    final int level = lines.optionalInt("level", 0);
    final long references = lines.optional("references", 0);
    final boolean nameRepeated = lines.member("nameRepeated");
    if (nameRepeated && !lines.bool()) {
      throw lines.refuse("Member \"nameRepeated\" is written only when it is true", null);
    }
    final int previous = lines.optionalInt("previous", -1);
    final int modified = lines.optionalInt("modified", -1);
    try {
      return new JsonReplayPathRecord(pathNodeKey, kind, name, nameKey, parent, left, right, firstChild, lastChild,
          children, descendants, level, references, nameRepeated, previous, modified);
    } catch (final IllegalArgumentException e) {
      throw lines.refuse(String.valueOf(e.getMessage()), e);
    }
  }

  private int nameKey() {
    lines.required("nameKey");
    final long nameKey = lines.integer();
    if (nameKey != (int) nameKey) {
      throw lines.refuse("Member \"nameKey\" is " + nameKey, null);
    }
    return (int) nameKey;
  }

  private JsonReplayRecord readNode(final long recordKey) {
    lines.required("kind");
    final String kindName = lines.string();
    final String name = lines.member("name")
        ? lines.string()
        : null;
    final NodeKind kind = NodeKinds.kind(kindName, name != null);
    if (kind == null) {
      throw lines.refuse("Unknown kind of node " + kindName, null);
    }
    final int nameKey = name == null
        ? -1
        : nameKey();
    final long parent = lines.optional("parent", -1);
    final long left = lines.optional("left", -1);
    final long right = lines.optional("right", -1);
    final long firstChild = lines.optional("first", -1);
    final long lastChild = lines.optional("last", -1);
    final long children = lines.optional("children", 0);
    final long descendants = lines.optional("descendants", 0);
    final long nodePath = lines.optional("path", -1);
    final int previous = lines.optionalInt("previous", -1);
    final int modified = lines.optionalInt("modified", -1);
    final long hash = withHashes && lines.member("hash")
        ? hash()
        : 0;
    final SirixDeweyID deweyID;
    if (withDeweyIDs) {
      lines.required("dewey");
      deweyID = deweyID();
    } else {
      // The document has the root id, whether or not the resource stores any.
      deweyID = recordKey == 0
          ? SirixDeweyID.newRootID()
          : null;
    }
    String string = null;
    Number number = null;
    boolean bool = false;
    switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> {
        lines.required("value");
        string = lines.string();
      }
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> number = NumberKinds.read(lines);
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> {
        lines.required("value");
        bool = lines.bool();
      }
      default -> {
        // The other kinds have no value.
      }
    }
    try {
      return new JsonReplayRecord(recordKey, kind, parent, left, right, firstChild, lastChild, children, descendants,
          nodePath, nameKey, previous, modified, hash, deweyID, name, string, number, bool);
    } catch (final IllegalArgumentException e) {
      throw lines.refuse(String.valueOf(e.getMessage()), e);
    }
  }

  private long hash() {
    final String text = lines.string();
    if (text.length() == 16) {
      try {
        final long hash = Long.parseUnsignedLong(text, 16);
        if (hash != 0 && HexFormat.of().toHexDigits(hash).equals(text)) {
          return hash;
        }
      } catch (final NumberFormatException e) {
        throw lines.refuse("The hash " + text + " is no hash", e);
      }
    }
    throw lines.refuse("The hash " + text + " is no hash", null);
  }

  private SirixDeweyID deweyID() {
    final String text = lines.string();
    try {
      final var id = new SirixDeweyID(text);
      if (id.toString().equals(text)) {
        return id;
      }
    } catch (final RuntimeException e) {
      throw lines.refuse("The DeweyID " + text + " is no DeweyID", e);
    }
    throw lines.refuse("The DeweyID " + text + " is no DeweyID", null);
  }
}
