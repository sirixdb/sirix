package io.sirix.transfer;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import org.jspecify.annotations.Nullable;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reader of the exported form written from FMT-701 alone: a JSON parser, SHA-256 and maps, and
 * nothing of SirixDB. It fails on everything the form does not allow.
 */
final class PlainReader {

  /** What the export says about one revision, and the document its lines add up to. */
  record Revision(int number, Instant committed, @Nullable String author, @Nullable String message, boolean reverted,
      long maxNodeKey, List<String> indexes, String document) {
  }

  private static final List<String> NODE_MEMBERS = List.of("node", "kind", "name", "nameKey", "parent", "left", "right",
      "first", "last", "children", "descendants", "path", "previous", "modified", "hash", "dewey", "value", "type");
  private static final List<String> PATH_MEMBERS = List.of("path", "kind", "name", "nameKey", "parent", "left", "right",
      "first", "last", "children", "descendants", "level", "references", "nameRepeated", "previous", "modified");
  private static final List<String> REVISION_MEMBERS =
      List.of("revision", "committed", "author", "message", "reverted", "maxNodeKey", "maxPathKey");
  private static final Map<String, Integer> GROUPS = Map.of("indexes", 1, "path", 2, "removedPath", 2, "node", 3,
      "removed", 3, "history", 4, "removedHistory", 4, "keptName", 5, "releasedName", 5);

  private final Map<String, List<Revision>> resources = new TreeMap<>();
  private final List<Revision> revisions = new ArrayList<>();
  private final Map<Long, JsonObject> nodes = new TreeMap<>();
  private final Map<Long, JsonObject> paths = new TreeMap<>();
  private final Map<Long, List<Integer>> histories = new TreeMap<>();
  private final Map<Long, String> keptNames = new TreeMap<>();
  private List<String> indexes = List.of();
  private @Nullable JsonObject resource;
  private @Nullable JsonObject revision;
  private int group;
  private long key;

  private PlainReader() {}

  /** Every resource with its revisions from 0. */
  static Map<String, List<Revision>> read(final byte[] export) throws CharacterCodingException {
    final var reader = new PlainReader();
    reader.lines(export);
    return reader.resources;
  }

  /** The revisions of one resource, from 0. */
  static List<Revision> revisions(final byte[] export, final String resource) throws CharacterCodingException {
    return requireNonNull(read(export).get(resource));
  }

  private void lines(final byte[] export) throws CharacterCodingException {
    final MessageDigest digest = sha256();
    int start = 0;
    int number = 0;
    int unchecked = 0;
    boolean checked = false;
    boolean ended = false;
    while (start < export.length) {
      int end = start;
      while (export[end] != '\n') {
        end++;
      }
      final String text =
          StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(export, start, end - start)).toString();
      final JsonObject line = JsonParser.parseString(text).getAsJsonObject();
      final String kind = line.keySet().iterator().next();
      assertTrue(!ended, "a line behind the end");
      if (kind.equals("check") || kind.equals("end")) {
        assertEquals(List.of(kind, "sha256"), List.copyOf(line.keySet()));
        assertEquals(number, line.get(kind).getAsInt());
        assertEquals(digest(digest, export, start), line.get("sha256").getAsString());
        checked = true;
        unchecked = 0;
      } else {
        assertTrue(++unchecked <= 4096, "too many lines without a check");
      }
      switch (kind) {
        case "check" -> {
          // Compared above.
        }
        case "sirixExport" -> {
          assertEquals(0, number);
          assertEquals("{\"sirixExport\":1,\"databaseType\":\"JSON\"}", text);
        }
        case "resource", "revision", "end" -> {
          finish(checked);
          if (kind.equals("resource")) {
            begin(line);
          } else if (kind.equals("revision")) {
            revision = line;
            requireOrder(line, REVISION_MEMBERS);
            group = 0;
          } else {
            finishResource();
            ended = true;
          }
        }
        default -> content(kind, line);
      }
      checked = kind.equals("check");
      start = end + 1;
      number++;
    }
    assertTrue(ended, "no end line");
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException e) {
      throw new AssertionError(e);
    }
  }

  private static String digest(final MessageDigest digest, final byte[] export, final int length) {
    digest.reset();
    digest.update(export, 0, length);
    return HexFormat.of().formatHex(digest.digest());
  }

  private void begin(final JsonObject line) {
    finishResource();
    assertEquals(List.of("resource", "settings", "revisions"), List.copyOf(line.keySet()));
    resource = line;
  }

  private void finishResource() {
    if (resource != null) {
      assertEquals(resource.get("revisions").getAsInt(), revisions.size() - 1, "revisions of the resource");
      resources.put(resource.get("resource").getAsString(), List.copyOf(revisions));
    }
    revisions.clear();
    nodes.clear();
    paths.clear();
    histories.clear();
    keptNames.clear();
    indexes = List.of();
    resource = null;
  }

  private void content(final String kind, final JsonObject line) {
    final Integer next = GROUPS.get(kind);
    assertNotNull(next, "unknown kind of line " + kind);
    assertTrue(requireNonNull(revision).get("revision").getAsInt() > 0, "revision 0 has no content");
    if (kind.equals("indexes")) {
      assertTrue(group < 1, "the definitions come first and once");
      group = 1;
      indexes = line.get(kind).getAsJsonArray().asList().stream().map(JsonElement::getAsString).toList();
      return;
    }
    final long current = line.get(kind).getAsLong();
    assertTrue(next > group || next == group && current > key, "order of the lines");
    group = next;
    key = current;
    switch (kind) {
      case "path" -> {
        requireOrder(line, PATH_MEMBERS);
        paths.put(key, line);
      }
      case "removedPath" -> assertNotNull(paths.remove(key));
      case "node" -> {
        requireOrder(line, NODE_MEMBERS);
        assertTrue(key <= revision.get("maxNodeKey").getAsLong());
        nodes.put(key, line);
      }
      case "removed" -> assertNotNull(nodes.remove(key));
      case "history" -> {
        final var entry =
            new ArrayList<>(histories.getOrDefault(key, List.of()).subList(0, line.get("keep").getAsInt()));
        line.get("add").getAsJsonArray().forEach(value -> entry.add(value.getAsInt()));
        assertEquals(entry.stream().sorted().toList(), entry);
        histories.put(key, entry);
      }
      case "removedHistory" -> assertNotNull(histories.remove(key));
      case "keptName" -> {
        assertEquals(List.of("keptName", "name"), List.copyOf(line.keySet()));
        keptNames.put(key, line.get("name").getAsString());
      }
      default -> assertNotNull(keptNames.remove(key));
    }
  }

  private static void requireOrder(final JsonObject line, final List<String> members) {
    int position = -1;
    for (final String member : line.keySet()) {
      final int next = members.indexOf(member);
      assertTrue(next > position, "member " + member + " of " + line);
      position = next;
    }
  }

  private void finish(final boolean checked) {
    if (revision == null) {
      return;
    }
    assertTrue(checked, "a revision ends with a check");
    requireNames();
    final int number = revision.get("revision").getAsInt();
    assertEquals(revisions.size(), number);
    final Instant committed = Instant.parse(revision.get("committed").getAsString());
    assertTrue(revisions.isEmpty() || revisions.getLast().committed().isBefore(committed));
    final JsonElement author = revision.get("author");
    final JsonElement message = revision.get("message");
    revisions.add(new Revision(number, committed, author == null
        ? null
        : author.getAsJsonObject().get("name").getAsString() + " " + author.getAsJsonObject().get("id").getAsString(),
        message == null
            ? null
            : message.getAsString(),
        revision.has("reverted"), revision.get("maxNodeKey").getAsLong(), indexes, document()));
    revision = null;
  }

  /**
   * FMT-503: a walk from the hash of a name ends at its key, and a removed name stays for a reason.
   */
  private void requireNames() {
    final Map<Long, String> names = new TreeMap<>(keptNames);
    for (final JsonObject node : nodes.values()) {
      if (node.has("name")) {
        final String name = node.get("name").getAsString();
        assertTrue(!keptNames.containsKey(node.get("nameKey").getAsLong()), "a name in use is no kept one");
        final String same = names.put(node.get("nameKey").getAsLong(), name);
        assertTrue(same == null || same.equals(name), "one name for a key");
      }
    }
    names.forEach((key, name) -> {
      long position = name.hashCode();
      while (position != key) {
        assertTrue(names.containsKey(position), "the walk for " + name + " ends in front of its key " + key);
        position++;
      }
    });
    keptNames.keySet().forEach(key -> assertTrue(names.containsKey(key + 1), "nothing stands behind " + key));
  }

  private JsonObject node(final long nodeKey) {
    return requireNonNull(nodes.get(nodeKey), () -> "no node " + nodeKey);
  }

  /** The document as text, from the links of the nodes; an empty one is {@code null}. */
  private String document() {
    if (nodes.isEmpty() || !node(0).has("first")) {
      return "null";
    }
    final var out = new StringBuilder();
    final int written = write(node(node(0).get("first").getAsLong()), 0, out);
    assertEquals(nodes.size() - 1, written, "every node is part of the tree");
    return out.toString();
  }

  private int write(final JsonObject node, final long parent, final StringBuilder out) {
    assertEquals(parent, node.get("parent").getAsLong());
    if (node.has("path") && requireNonNull(resource).get("settings").getAsJsonObject().get("pathSummary").getAsBoolean()
        && node.get("path").getAsLong() != 0) {
      assertTrue(paths.containsKey(node.get("path").getAsLong()), "the class of the node exists");
    }
    if (node.has("name")) {
      out.append(PlainDocument.quoted(node.get("name").getAsString())).append(':');
    }
    final String kind = node.get("kind").getAsString();
    switch (kind) {
      case "string" -> out.append(PlainDocument.quoted(node.get("value").getAsString()));
      case "number", "boolean" -> out.append(node.get("value").getAsString());
      case "null" -> out.append("null");
      case "object", "array" -> {
        out.append(kind.equals("object")
            ? '{'
            : '[');
        int written = 1;
        long left = -1;
        JsonElement next = node.get("first");
        while (next != null) {
          final JsonObject child = node(next.getAsLong());
          assertEquals(left, child.has("left")
              ? child.get("left").getAsLong()
              : -1);
          if (left != -1) {
            out.append(',');
          }
          written += write(child, node.get("node").getAsLong(), out);
          left = child.get("node").getAsLong();
          next = child.get("right");
        }
        assertEquals(left, node.has("last")
            ? node.get("last").getAsLong()
            : -1);
        out.append(kind.equals("object")
            ? '}'
            : ']');
        return written;
      }
      default -> throw new AssertionError("unknown kind of node " + kind);
    }
    return 1;
  }
}
