package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import it.unimi.dsi.fastutil.longs.LongSets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-309, clause 1: a subtree that occurs once in the stored and once in the new document, and
 * that is not too small to say something, keeps the keys of all its nodes. Clause 6: the members of
 * a JSON object that is kept are kept by their names, and this comes first. The subtrees are
 * compared as text, without the hashes and steps of the import.
 */
@Verifies("JAPI-309")
final class ImportIdentityPropertyTest {

  private static final int SIGNIFICANT = 12;

  /** The nodes of one subtree in document order, or none if the subtree occurs more than once. */
  private record Subtree(@Nullable List<Long> keys) {
  }

  /** What a visit of a subtree found. */
  private record Visit(String text, List<Long> keys, int weight) {
  }

  @Property(tries = 100)
  void anXmlSubtreeThatIsUniqueInBothDocumentsKeepsItsKeys(@ForAll final long seed, @ForAll final boolean withIds,
      @ForAll final VersioningType versioning, @ForAll @IntRange(max = 40) final int size) throws IOException {
    final Random random = new Random(seed);
    final XmlModel stored = XmlModel.random(random, size);
    final XmlModel imported = stored.edited(random, 1 + random.nextInt(8));
    final Path directory = Files.createTempDirectory("import-identity").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      for (final XmlModel model : List.of(stored, imported)) {
        final String resource = model == stored
            ? "stored"
            : "imported";
        database.createResource(ResourceConfiguration.newBuilder(resource).versioningApproach(versioning).build());
        try (final XmlResourceSession session = database.beginResourceSession(resource);
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          model.write(writer);
        }
      }
      try (final XmlResourceSession session = database.beginResourceSession("stored");
          final XmlResourceSession source = database.beginResourceSession("imported")) {
        try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
            final XmlNodeTrx writer = session.beginNodeTrx();
            // An id that no element has must not change anything.
            final FMSE fmse = withIds
                ? FMSE.createWithIdentifier(new QNm("no-such-id"))
                : FMSE.createInstance()) {
          fmse.diff(writer, reader);
        }
        try (final XmlNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(1);
            final XmlNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(2)) {
          assertUniqueSubtreesKept(subtrees(before, () -> describe(before)), subtrees(after, () -> describe(after)),
              LongSets.EMPTY_SET);
        }
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  @Property(tries = 100)
  void aJsonSubtreeThatIsUniqueInBothDocumentsKeepsItsKeys(@ForAll final long seed,
      @ForAll final VersioningType versioning, @ForAll @IntRange(max = 40) final int size) throws IOException {
    final Random random = new Random(seed);
    final JsonModel stored = JsonModel.random(random, size);
    final JsonModel imported = stored.edited(random, 1 + random.nextInt(8));
    final Path directory = Files.createTempDirectory("import-identity").resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      for (final JsonModel model : List.of(stored, imported)) {
        final String resource = model == stored
            ? "stored"
            : "imported";
        database.createResource(ResourceConfiguration.newBuilder(resource).versioningApproach(versioning).build());
        try (final JsonResourceSession session = database.beginResourceSession(resource);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(model.toString()));
        }
      }
      try (final JsonResourceSession session = database.beginResourceSession("stored");
          final JsonResourceSession source = database.beginResourceSession("imported")) {
        try (final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
            final JsonNodeTrx writer = session.beginNodeTrx();
            final JsonFMSE fmse = JsonFMSE.createInstance()) {
          fmse.diff(writer, reader);
        }
        try (final JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(1);
            final JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(2)) {
          assertUniqueSubtreesKept(subtrees(before, () -> describe(before)), subtrees(after, () -> describe(after)),
              membersKeptByName(before, after));
        }
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  @Property(tries = 40)
  void uniquePartsOfAnySizeKeepTheirKeysAcrossNewWrappers(@ForAll final long seed, @ForAll final boolean xml,
      @ForAll @IntRange(min = 2, max = 20) final int count) throws IOException {
    final Random random = new Random(seed);
    final List<String> texts = new ArrayList<>();
    final List<String> stored = new ArrayList<>();
    final List<String> imported = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final String text = Character.toString((char) ('a' + i)).repeat(1 + random.nextInt(16));
      texts.add(text);
      stored.add(xml
          ? "<p>" + text + "</p>"
          : "\"" + text + "\"");
    }
    for (int i = count - 1; i >= 0; i--) {
      imported.add(xml
          ? "<q>" + stored.get(i) + "</q>"
          : "[" + stored.get(i) + "]");
    }
    imported.add(xml
        ? "<p>new</p>"
        : "\"new\"");
    final String before = xml
        ? "<l>" + String.join("", stored) + "</l>"
        : "[" + String.join(",", stored) + "]";
    final String after = xml
        ? "<l>" + String.join("", imported) + "</l>"
        : "[" + String.join(",", imported) + "]";
    final Path directory = Files.createTempDirectory("unique-small-import");
    try {
      final ImportFixture.Identity identity = xml
          ? ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, before, after, UnaryOperator.identity(),
              UnaryOperator.identity())
          : ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, before, after, UnaryOperator.identity(),
              UnaryOperator.identity());
      for (final String text : texts) {
        assertEquals(requireNonNull(identity.before().get(text)).key(),
            requireNonNull(identity.after().get(text)).key(), text);
        if (xml) {
          assertEquals(requireNonNull(identity.before().get(text)).parent(),
              requireNonNull(identity.after().get(text)).parent(), text);
        }
      }
    } finally {
      Files.deleteIfExists(directory);
    }
  }

  /**
   * Checks clause 6 for each object that is in both revisions, and returns the members it is about.
   */
  private static LongSet membersKeptByName(final JsonNodeReadOnlyTrx before, final JsonNodeReadOnlyTrx after) {
    final LongSet kept = new LongOpenHashSet();
    for (long key = 1; key <= before.getMaxNodeKey(); key++) {
      if (before.moveTo(key) && after.moveTo(key) && isObject(before) && isObject(after)) {
        final long object = key;
        final Map<String, Long> newMembers = members(after);
        members(before).forEach((name, member) -> {
          final Long newMember = newMembers.get(name);
          if (newMember != null && before.moveTo(member) && after.moveTo(newMember)
              && before.getKind() == after.getKind()) {
            assertEquals(member, newMember, () -> name + " of the object " + object);
            kept.add(member.longValue());
          }
        });
      }
    }
    return kept;
  }

  private static boolean isObject(final JsonNodeReadOnlyTrx reader) {
    return reader.getKind() == NodeKind.OBJECT || reader.getKind() == NodeKind.OBJECT_NAMED_OBJECT;
  }

  /** The first member of each name of the current object. */
  private static Map<String, Long> members(final JsonNodeReadOnlyTrx reader) {
    final Map<String, Long> members = new HashMap<>();
    for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
      members.putIfAbsent(reader.getName().getLocalName(), reader.getNodeKey());
    }
    return members;
  }

  private static void assertUniqueSubtreesKept(final Map<String, Subtree> before, final Map<String, Subtree> after,
      final LongSet keptByName) {
    before.forEach((text, subtree) -> {
      final Subtree partner = after.get(text);
      if (partner != null && partner.keys() != null && subtree.keys() != null
          && !keptByName.contains(subtree.keys().getFirst().longValue())
          && !keptByName.contains(partner.keys().getFirst().longValue())) {
        assertEquals(subtree.keys(), partner.keys(), text);
      }
    });
  }

  @FunctionalInterface
  private interface Describer {
    /** The current node itself, with the number of letters behind the last line break. */
    String describe();
  }

  /** All significant subtrees below the outermost nodes, by their text. */
  private static Map<String, Subtree> subtrees(final NodeCursor cursor, final Describer describer) {
    final Map<String, Subtree> subtrees = new HashMap<>();
    cursor.moveToDocumentRoot();
    visitChildren(cursor, describer, subtrees, 0, new StringBuilder(), new ArrayList<>());
    return subtrees;
  }

  private static int visitChildren(final NodeCursor cursor, final Describer describer,
      final Map<String, Subtree> subtrees, final int depth, final StringBuilder text, final List<Long> keys) {
    int weight = 0;
    for (boolean more = cursor.moveToFirstChild(); more;) {
      final Visit visit = visit(cursor, describer, subtrees, depth + 1);
      text.append(visit.text());
      keys.addAll(visit.keys());
      weight += visit.weight();
      if (depth > 0 && visit.weight() >= SIGNIFICANT) {
        subtrees.merge(visit.text(), new Subtree(visit.keys()), (first, second) -> new Subtree(null));
      }
      more = cursor.moveToRightSibling();
      if (!more) {
        cursor.moveToParent();
      }
    }
    return weight;
  }

  private static Visit visit(final NodeCursor cursor, final Describer describer, final Map<String, Subtree> subtrees,
      final int depth) {
    final String own = describer.describe();
    final int split = own.lastIndexOf('\n');
    final StringBuilder text = new StringBuilder("(").append(own, 0, split);
    final List<Long> keys = new ArrayList<>(List.of(cursor.getNodeKey()));
    final int weight =
        1 + Integer.parseInt(own.substring(split + 1)) + visitChildren(cursor, describer, subtrees, depth, text, keys);
    return new Visit(text.append(')').toString(), keys, weight);
  }

  private static String describe(final XmlNodeReadOnlyTrx reader) {
    final long key = reader.getNodeKey();
    final StringBuilder text = new StringBuilder(reader.getKind().name());
    long letters = 0;
    if (reader.getKind() == NodeKind.ELEMENT) {
      text.append(name(reader.getName()));
      final List<String> properties = new ArrayList<>();
      for (int i = 0; i < reader.getAttributeCount(); i++) {
        reader.moveToAttribute(i);
        properties.add('@' + name(reader.getName()) + '=' + reader.getValue());
        letters += letters(reader.getValue());
        reader.moveTo(key);
      }
      for (int i = 0; i < reader.getNamespaceCount(); i++) {
        reader.moveToNamespace(i);
        properties.add('#' + name(reader.getName()));
        reader.moveTo(key);
      }
      properties.stream().sorted().forEach(text::append);
    } else {
      if (reader.getKind() == NodeKind.PROCESSING_INSTRUCTION) {
        text.append(name(reader.getName()));
      }
      text.append('=').append(reader.getValue());
      letters = letters(reader.getValue());
    }
    return text.append('\n').append(letters).toString();
  }

  private static String name(final QNm name) {
    return name.getPrefix() + ':' + name.getLocalName() + '{' + name.getNamespaceURI() + '}';
  }

  private static String describe(final JsonNodeReadOnlyTrx reader) {
    final NodeKind kind = reader.getKind();
    final StringBuilder text = new StringBuilder(kind.name());
    if (kind.isFusedAnyNamed()) {
      text.append(reader.getName().getLocalName());
    }
    final String value = switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> reader.getValue();
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> reader.getNumberValue().toString();
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> reader.getBooleanValue()
          ? "1"
          : "0";
      default -> "";
    };
    return text.append('=').append(value).append('\n').append(letters(value)).toString();
  }

  private static long letters(final String value) {
    return value.chars().filter(Character::isLetter).count();
  }
}
