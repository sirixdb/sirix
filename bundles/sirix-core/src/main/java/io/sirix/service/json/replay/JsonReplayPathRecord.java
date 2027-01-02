package io.sirix.service.json.replay;

import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * A class of the path summary, detached from its source: its place, name and reference count,
 * without its statistics. {@code nameRepeated} is the flag of a repeated member name (FMT-506).
 * Class 0 is the root of the summary and has only children.
 */
public record JsonReplayPathRecord(long key, NodeKind kind, @Nullable String name, int nameKey, long parent, long left,
    long right, long firstChild, long lastChild, long childCount, long descendantCount, int level, long references,
    boolean nameRepeated, int previousRevision, int lastModifiedRevision) {

  public JsonReplayPathRecord {
    requireNonNull(kind);
    if (key < 0 || parent < -1 || left < -1 || right < -1 || firstChild < -1 || lastChild < -1 || childCount < 0
        || descendantCount < 0 || level < 0 || references < 0) {
      throw new IllegalArgumentException("Invalid path keys or counts");
    }
    if ((key == 0) != (kind == NodeKind.JSON_DOCUMENT)) {
      throw new IllegalArgumentException("Only the root of the path summary has key zero");
    }
    if ((key == 0) != (name == null)) {
      throw new IllegalArgumentException("Every class but the root of the path summary has a name");
    }
    if (nameRepeated && kind != NodeKind.OBJECT_NAMED_OBJECT) {
      throw new IllegalArgumentException("Only the name of a field can be repeated in an object");
    }
  }
}
