/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Node;
import io.sirix.losssearch.Model.Rec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;

/** Applies a flat diff to the model of one revision as JAPI-306 says and compares with the other. */
final class Patch {

  private final Rec[] goal;
  private final String where;
  private final Map<Long, Node> here = new HashMap<>();
  private final Map<Long, Node> there = new HashMap<>();
  private final Node document;

  Patch(final Rec[] from, final Rec[] goal, final String where) {
    this.goal = goal;
    this.where = where;
    document = tree(from, here);
    tree(goal, there);
  }

  private static Node tree(final Rec[] records, final Map<Long, Node> nodes) {
    final Node root = new Node(Model.DOCUMENT, null, null);
    root.key = 0;
    nodes.put(0L, root);
    for (final Rec rec : records) {
      final Node node = rec.node();
      node.parent = nodes.get(rec.parent());
      node.parent.children.add(node);
      nodes.put(rec.key(), node);
    }
    return root;
  }

  private Node find(final long key, final String why) {
    final Node node = here.get(key);
    if (node == null) {
      throw new Wrong(where + ": " + why + " names key " + key + ", which is not there");
    }
    return node;
  }

  private void forget(final Node node) {
    here.remove(node.key);
    node.children.forEach(this::forget);
  }

  private Node bring(final long key) {
    final Node source = there.get(key);
    if (source == null) {
      throw new Wrong(where + ": an operation brings key " + key + ", which the goal does not hold");
    }
    return copy(source);
  }

  private Node copy(final Node source) {
    final Node node = new Node(source.kind, source.name, source.value);
    node.key = source.key;
    if (here.put(node.key, node) != null) {
      throw new Wrong(where + ": key " + node.key + " would be there twice");
    }
    for (final Node child : source.children) {
      final Node c = copy(child);
      c.parent = node;
      node.children.add(c);
    }
    return node;
  }

  void apply(final JsonArray operations) {
    final List<JsonObject> inserts = new ArrayList<>();
    final List<JsonObject> replaces = new ArrayList<>();
    for (final JsonElement element : operations) {
      final Entry<String, JsonElement> operation = element.getAsJsonObject().entrySet().iterator().next();
      final JsonObject body = operation.getValue().getAsJsonObject();
      switch (operation.getKey()) {
        case "delete" -> {
          final Node node = find(body.get("nodeKey").getAsLong(), "delete");
          node.parent.children.remove(node);
          forget(node);
        }
        case "replace" -> replaces.add(body);
        case "update" -> {
          final Node node = find(body.get("nodeKey").getAsLong(), "update");
          if (body.has("name")) {
            node.name = body.get("name").getAsString();
          }
          if (body.has("value")) {
            final JsonElement value = body.get("value");
            node.value = value.isJsonNull()
                ? null
                : value.getAsJsonPrimitive().isBoolean()
                    ? (Object) value.getAsBoolean()
                    : value.getAsJsonPrimitive().isNumber()
                        ? value.getAsBigDecimal()
                        : value.getAsString();
          }
        }
        case "insert" -> inserts.add(body);
        default -> throw new Wrong(where + ": unknown operation " + operation.getKey());
      }
    }
    // A replaced node goes first: the replacing one may be a node that was below it.
    final List<Node> places = new ArrayList<>();
    for (final JsonObject body : replaces) {
      final Node old = find(body.get("oldNodeKey").getAsLong(), "replace");
      places.add(old);
      forget(old);
    }
    for (int i = 0; i < places.size(); i++) {
      final Node old = places.get(i);
      final Node fresh = bring(replaces.get(i).get("newNodeKey").getAsLong());
      fresh.parent = old.parent;
      old.parent.children.set(old.index(), fresh);
    }
    // The order of inserts has no meaning: take each when its place is there.
    while (!inserts.isEmpty()) {
      final int before = inserts.size();
      for (int i = 0; i < inserts.size(); i++) {
        final JsonObject body = inserts.get(i);
        final Node place = here.get(body.get("insertPositionNodeKey").getAsLong());
        if (place == null) {
          continue;
        }
        final Node fresh = bring(body.get("nodeKey").getAsLong());
        final boolean first = "asFirstChild".equals(body.get("insertPosition").getAsString());
        fresh.parent = first
            ? place
            : place.parent;
        fresh.parent.children.add(first
            ? 0
            : place.index() + 1, fresh);
        inserts.remove(i--);
      }
      if (inserts.size() == before) {
        throw new Wrong(where + ": no place for " + inserts.getFirst());
      }
    }
    final List<Node> found = new ArrayList<>();
    for (final Node child : document.children) {
      child.collect(found, true);
    }
    for (int i = 0; i < Math.max(found.size(), goal.length); i++) {
      final Rec rec = i < goal.length
          ? goal[i]
          : null;
      final Node node = i < found.size()
          ? found.get(i)
          : null;
      if (rec == null || node == null || rec.key() != node.key || rec.kind() != node.kind
          || rec.parent() != node.parent.key || !sameName(rec.name(), node.name)
          || !Model.sameValue(rec.value(), node.value)) {
        throw new Wrong(where + ": applied, it gives at " + i + " " + (node == null
            ? "nothing"
            : "key " + node.key + " " + Model.brief(node.name) + "=" + Model.brief(node.value)) + ", expected "
            + Model.brief(rec));
      }
    }
  }

  /** Finding 8: names with one hash code may have had one key, and then a diff does not tell them apart. */
  private static boolean sameName(final String one, final String other) {
    return Objects.equals(one, other)
        || Scenario.AVOID && one != null && other != null && one.hashCode() == other.hashCode();
  }
}
