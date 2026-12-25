package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

/**
 * Net-effect input for REST-308. Commit operations are hints of affected identities, not endpoint
 * classifications. Both endpoint ancestor paths are included, so moves, cancellation of
 * intermediate operations and descendants of new/deleted subtrees are resolved by the same oracle.
 */
public final class DiffReadCandidates {
  private static final long NO_PARENT = Fixed.NULL_NODE_KEY.getStandardProperty();
  private final LongOpenHashSet keys = new LongOpenHashSet();
  private final LongOpenHashSet structuralKeys = new LongOpenHashSet();
  private final LongOpenHashSet touched = new LongOpenHashSet();
  private final LongOpenHashSet changedParents = new LongOpenHashSet();
  private final LongOpenHashSet affectedAncestors = new LongOpenHashSet();
  private final Long2IntOpenHashMap affectedChildren = new Long2IntOpenHashMap();

  /**
   * Consume a validated step; callers must establish its identity and integrity first. It reads no
   * record and no file, so it needs no cancellation check of its own (REST-310).
   */
  public void addStep(final JsonArray operations) {
    for (int i = 0; i < operations.size(); i++) {
      final JsonObject operation = operations.get(i).getAsJsonObject();
      final JsonObject update = operation.getAsJsonObject("update");
      if (update != null) {
        keys.add(update.get("nodeKey").getAsLong());
        continue;
      }
      final JsonObject insert = operation.getAsJsonObject("insert");
      if (insert != null) {
        structural(insert.get("nodeKey").getAsLong());
        continue;
      }
      final JsonObject delete = operation.getAsJsonObject("delete");
      if (delete != null) {
        structural(delete.get("nodeKey").getAsLong());
        continue;
      }
      final JsonObject replacement = operation.getAsJsonObject("replace");
      if (replacement == null) {
        throw new IllegalArgumentException("Unknown validated update operation");
      }
      structural(replacement.get("oldNodeKey").getAsLong());
      structural(replacement.get("newNodeKey").getAsLong());
    }
  }

  void structural(final long key) {
    keys.add(key);
    structuralKeys.add(key);
  }

  void childListChanged(final long parent) {
    keys.add(parent);
    changedParents.add(parent);
  }

  void updated(final long key) {
    keys.add(key);
  }

  /**
   * Finds the ancestors of the affected keys at both endpoints.
   *
   * @param allowance what the cursor positionings are paid from
   * @return {@code false} when the allowance did not suffice; the instance is then unusable
   */
  boolean resolve(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader, final DiffReadWork work,
      final DiffReadAllowance allowance) {
    final Long2LongOpenHashMap oldParents = new Long2LongOpenHashMap();
    return resolveSide(oldReader, false, oldParents, work, allowance)
        && resolveSide(newReader, true, oldParents, work, allowance);
  }

  private boolean resolveSide(final JsonNodeReadOnlyTrx reader, final boolean newSide,
      final Long2LongOpenHashMap oldParents, final DiffReadWork work, final DiffReadAllowance allowance) {
    // Separate side-local visited keys: a node present at both endpoints
    // can have different ancestor paths after a move.
    final LongOpenHashSet visited = new LongOpenHashSet(keys.size());
    final LongIterator iterator = keys.iterator();
    final long maxKey = reader.getMaxNodeKey();
    while (iterator.hasNext()) {
      final long key = iterator.nextLong();
      if (key > maxKey) {
        continue;
      }
      if (!allowance.spend(1)) {
        return false;
      }
      work.position(key, reader);
      if (!reader.moveTo(key)) {
        continue;
      }
      if (structuralKeys.contains(key)) {
        changedParents.add(reader.getParentKey());
      }
      long current = key;
      while (visited.add(current)) {
        touched.add(current);
        if (current == 0) {
          break;
        }
        final long child = current;
        current = reader.getParentKey();
        // Count the union of affected direct children. A deletion can reach a
        // retained ancestor through only the old side; a move can reach it
        // through both, without duplicating an identical parent-child edge.
        if (!newSide) {
          oldParents.put(child, current);
          affectedChildren.addTo(current, 1);
        } else if (oldParents.getOrDefault(child, NO_PARENT) != current) {
          affectedChildren.addTo(current, 1);
        }
        affectedAncestors.add(current);
        if (visited.contains(current)) {
          break;
        }
        if (!allowance.spend(1)) {
          return false;
        }
        work.position(current, reader);
        if (!reader.moveTo(current)) {
          throw new IllegalStateException("Missing ancestor in committed revision");
        }
      }
    }
    return true;
  }

  boolean touches(final long key) {
    return touched.contains(key);
  }

  boolean affectsDescendants(final long key) {
    return affectedAncestors.contains(key) || changedParents.contains(key);
  }

  int affectedChildren(final long parent) {
    return affectedChildren.get(parent);
  }

  boolean changesChildren(final long key) {
    return changedParents.contains(key);
  }
}
