package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.WritePrecondition;
import io.sirix.api.WritePrecondition.InsertionSide;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongLinkedOpenHashSet;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Properties of the conditional check of TXN-311 over random edit scripts, one commit per edit by a
 * writer of its own. The same script is applied to a resource without node hashes and to one with
 * rolling hashes.
 *
 * <ul>
 * <li><b>Sound.</b> A subtree the check accepts for a token revision is unchanged: the node exists
 * in that revision and at the head, and both serialize to the same text. The oracle is the
 * serializer, which shares nothing with the stamps the check reads.</li>
 * <li><b>Hash independent.</b> Every verdict, for every target kind, node and token revision, is
 * the same on both resources.</li>
 * <li><b>Any commit invalidates the resource.</b> The resource-level form is accepted exactly for
 * the head revision.</li>
 * <li><b>Insertion points.</b> An accepted sibling point still lies between the same two records
 * under the same parent.</li>
 * </ul>
 *
 * <p>
 * The check may be conservative, so nothing here asserts that an unchanged target is accepted; the
 * conformance tests state the cases that must be.
 * </p>
 */
class ConditionalWritePropertyTest {

  private static final String RESOURCE = "resource";

  private static final String DOCUMENT = "[{\"k\":0,\"v\":[1,2]},{\"k\":1,\"v\":[3,4]},7,\"s\",[]]";

  private static final long NO_KEY = -1L;

  private enum Op {
    SET_VALUE, INSERT_RIGHT, INSERT_FIRST_CHILD, REMOVE, MOVE_RIGHT, EMPTY_COMMIT
  }

  /** One edit: {@code target} and {@code other} pick records by position in document order. */
  record Edit(Op op, int target, int other) {
  }

  @Provide
  Arbitrary<List<Edit>> edits() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 63);
    return Combinators.combine(Arbitraries.of(Op.values()), position, position).as(Edit::new).list().ofMaxSize(6);
  }

  @Property(tries = 30)
  void acceptedTargetsAreUnchangedAndVerdictsIgnoreHashing(@ForAll("edits") final List<Edit> edits) {
    final Path directory = createDirectory();
    try (final Database<JsonResourceSession> plainDb = create(directory.resolve("plain"), HashType.NONE);
        final Database<JsonResourceSession> hashedDb = create(directory.resolve("hashed"), HashType.ROLLING);
        final JsonResourceSession plain = plainDb.beginResourceSession(RESOURCE);
        final JsonResourceSession hashed = hashedDb.beginResourceSession(RESOURCE)) {
      final LongLinkedOpenHashSet everSeen = new LongLinkedOpenHashSet();
      everSeen.addAll(keysAtHead(plain));
      for (final Edit edit : edits) {
        final LongArrayList keys = keysAtHead(plain);
        assertEquals(keys, keysAtHead(hashed), "both resources allocate the same node keys");
        final long target = keys.getLong(edit.target() % keys.size());
        final long other = keys.getLong(edit.other() % keys.size());
        final boolean applied = apply(plain, edit.op(), target, other);
        assertEquals(applied, apply(hashed, edit.op(), target, other), "the edit applies to both or to neither");
        everSeen.addAll(keysAtHead(plain));
      }
      final int head = plain.getMostRecentRevisionNumber();
      assertEquals(1 + edits.size(), head);
      assertEquals(head, hashed.getMostRecentRevisionNumber());

      final long plainId = plain.getResourceConfig().getIncarnationId();
      final long hashedId = hashed.getResourceConfig().getIncarnationId();
      try (final JsonNodeTrx plainWriter = plain.beginNodeTrx();
          final JsonNodeTrx hashedWriter = hashed.beginNodeTrx()) {
        for (int revision = 0; revision <= head; revision++) {
          final Failure resource = verdict(plainWriter, WritePrecondition.resourceUnchanged(plainId, revision));
          assertEquals(resource, verdict(hashedWriter, WritePrecondition.resourceUnchanged(hashedId, revision)));
          assertEquals(revision == head, resource == null, "the resource is unchanged exactly at the head");

          for (final long key : everSeen) {
            final Failure subtree = verdict(plainWriter, WritePrecondition.subtreeUnchanged(plainId, revision, key));
            assertEquals(subtree, verdict(hashedWriter, WritePrecondition.subtreeUnchanged(hashedId, revision, key)),
                "subtree of " + key + " since " + revision);
            if (subtree == null) {
              final String then = serialize(plain, revision, key);
              assertTrue(then != null, "an accepted node " + key + " exists in the token revision " + revision);
              assertEquals(then, serialize(plain, head, key),
                  "an accepted subtree of " + key + " reads the same in revision " + revision + " and at the head");
            }
            assertSiblingPoint(plain, plainWriter, plainId, hashedWriter, hashedId, revision, head, key);
          }
        }
      }
    } finally {
      deleteDirectory(directory);
    }
  }

  private static void assertSiblingPoint(final JsonResourceSession plain, final JsonNodeTrx plainWriter,
      final long plainId, final JsonNodeTrx hashedWriter, final long hashedId, final int revision, final int head,
      final long key) {
    final long[] atHead = parentAndRightSibling(plain, head, key);
    if (atHead == null || atHead[0] == 0L) {
      // Gone, or a child of the document root, which has no sibling insert in JSON.
      return;
    }
    final Failure point = verdict(plainWriter,
        WritePrecondition.insertionPointUnchanged(plainId, revision, atHead[0], key, InsertionSide.RIGHT_SIBLING));
    assertEquals(point,
        verdict(hashedWriter,
            WritePrecondition.insertionPointUnchanged(hashedId, revision, atHead[0], key, InsertionSide.RIGHT_SIBLING)),
        "point after " + key + " since " + revision);
    if (point == null) {
      final long[] then = parentAndRightSibling(plain, revision, key);
      assertTrue(then != null, "the anchor " + key + " of an accepted point exists in revision " + revision);
      assertEquals(then[0], atHead[0], "the anchor of an accepted point kept its parent");
      assertEquals(then[1], atHead[1], "an accepted point still lies before the same record");
    }
  }

  private static Failure verdict(final JsonNodeTrx writer, final WritePrecondition precondition) {
    try {
      writer.checkPrecondition(precondition);
      return null;
    } catch (final SirixPreconditionFailedException failure) {
      return failure.getFailure();
    }
  }

  /** Applies one edit as its own commit; an edit that does not fit its target commits nothing new. */
  private static boolean apply(final JsonResourceSession session, final Op op, final long target, final long other) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.moveTo(target);
      final NodeKind kind = wtx.getKind();
      final NodeKind parentKind = wtx.getParentKind();
      final boolean arrayItem = parentKind == NodeKind.ARRAY || parentKind == NodeKind.OBJECT_NAMED_ARRAY;
      boolean applied = true;
      switch (op) {
        case SET_VALUE -> {
          if (kind == NodeKind.NUMBER_VALUE || kind == NodeKind.OBJECT_NAMED_NUMBER) {
            wtx.setNumberValue(1000 + session.getMostRecentRevisionNumber());
          } else if (kind == NodeKind.STRING_VALUE) {
            wtx.setStringValue("s" + session.getMostRecentRevisionNumber());
          } else {
            applied = false;
          }
        }
        case INSERT_RIGHT -> {
          if (arrayItem) {
            wtx.insertNumberValueAsRightSibling(99);
          } else {
            applied = false;
          }
        }
        case INSERT_FIRST_CHILD -> {
          if (kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY) {
            wtx.insertNumberValueAsFirstChild(98);
          } else {
            applied = false;
          }
        }
        case REMOVE -> {
          if (parentKind != NodeKind.JSON_DOCUMENT) {
            wtx.remove();
          } else {
            applied = false;
          }
        }
        case MOVE_RIGHT -> {
          // Reorder two scalar items: the moved record goes directly after the other one.
          wtx.moveTo(other);
          final boolean otherIsScalarItem =
              (wtx.getKind() == NodeKind.NUMBER_VALUE || wtx.getKind() == NodeKind.STRING_VALUE)
                  && (wtx.getParentKind() == NodeKind.ARRAY || wtx.getParentKind() == NodeKind.OBJECT_NAMED_ARRAY);
          final boolean targetIsScalarItem =
              arrayItem && (kind == NodeKind.NUMBER_VALUE || kind == NodeKind.STRING_VALUE);
          if (otherIsScalarItem && targetIsScalarItem && other != target
              && (!wtx.hasRightSibling() || wtx.getRightSiblingKey() != target)) {
            wtx.moveSubtreeToRightSibling(target);
          } else {
            applied = false;
          }
        }
        case EMPTY_COMMIT -> applied = false;
      }
      wtx.commit();
      return applied;
    }
  }

  private static LongArrayList keysAtHead(final JsonResourceSession session) {
    final LongArrayList keys = new LongArrayList();
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
        keys.add(axis.nextLong());
      }
    }
    return keys;
  }

  /**
   * The serialized subtree of {@code key} in {@code revision}, or {@code null} if it is not there.
   */
  private static String serialize(final JsonResourceSession session, final int revision, final long key) {
    if (revision == 0) {
      return null;
    }
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      if (!rtx.moveTo(key)) {
        return null;
      }
    }
    final StringWriter text = new StringWriter();
    JsonSerializer.newBuilder(session, text, revision).startNodeKey(key).build().call();
    return text.toString();
  }

  private static long[] parentAndRightSibling(final JsonResourceSession session, final int revision, final long key) {
    if (revision == 0) {
      return null;
    }
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      if (!rtx.moveTo(key)) {
        return null;
      }
      return new long[] {rtx.getParentKey(), rtx.hasRightSibling()
          ? rtx.getRightSiblingKey()
          : NO_KEY};
    }
  }

  private static Database<JsonResourceSession> create(final Path path, final HashType hashType) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashType).build());
    try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }
    return database;
  }

  private static Path createDirectory() {
    try {
      return Files.createTempDirectory("conditional-write-property");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void deleteDirectory(final Path directory) {
    try {
      Files.walkFileTree(directory, new SimpleFileVisitor<>() {
        @Override
        public FileVisitResult visitFile(final Path file, final BasicFileAttributes attributes) throws IOException {
          Files.delete(file);
          return FileVisitResult.CONTINUE;
        }

        @Override
        public FileVisitResult postVisitDirectory(final Path dir, final IOException failure) throws IOException {
          Files.delete(dir);
          return FileVisitResult.CONTINUE;
        }
      });
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
