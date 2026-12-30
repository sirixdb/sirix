package io.sirix.service.json.serialize;

import io.sirix.service.json.serialize.JsonReadModel.Metadata;
import io.sirix.service.json.serialize.JsonReadModel.Read;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.FieldSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST-224: every combination of the read parameters over every node of a small document. */
@Verifies("REST-224")
final class JsonReadTableTest {
  private static final List<String> DOCUMENTS = JsonReadModel.DOCUMENTS;
  private static final Long[] LEVELS = {null, 0L, 1L, 2L, 3L};
  private static final Long[] CHILDREN = {null, 1L, 2L};
  private static final Long[] NODES = {null, 0L, 1L, 2L, 3L, 4L, 5L, 6L};
  private static final List<Long> UNREACHED = List.of(Long.MIN_VALUE, -(1L << 32) + 1, -(1L << 31) - 1, -1L, 0L, 100L,
      (1L << 31) - 1, 1L << 31, 1L << 32, (1L << 32) + 1, (1L << 32) + 2, Long.MAX_VALUE - 1, Long.MAX_VALUE);

  @TempDir
  Path directory;

  @ParameterizedTest
  @FieldSource("DOCUMENTS")
  void everyReadAnswersTheStoredDocument(final String document) {
    final var model = new JsonReadModel(document);
    final var wrong = new ArrayList<String>();
    int reads = 0;
    try (final var stored = new JsonReadFixture(directory.resolve("db"), document)) {
      for (long nodeId = 0; nodeId <= model.size(); nodeId++) {
        for (final Read whole : combinations(nodeId)) {
          for (final Read read : withPages(model, whole)) {
            reads++;
            try {
              model.check(read, stored.answer(read, reads % 2 == 0, 1));
            } catch (final AssertionError e) {
              wrong.add(e.getMessage());
            }
          }
        }
      }
    }
    assertEquals(List.of(), wrong.subList(0, Math.min(5, wrong.size())),
        wrong.size() + " of " + reads + " answers are wrong");
  }

  /** A read of several revisions holds the answer of each one in the documented envelope. */
  @ParameterizedTest
  @FieldSource("DOCUMENTS")
  void everyRevisionOfAnEnvelopeHoldsItsAnswer(final String document) {
    final var model = new JsonReadModel(document);
    try (final var stored = new JsonReadFixture(directory.resolve("db"), document)) {
      for (final Metadata metadata : Metadata.values()) {
        for (final Long nodes : NODES) {
          final Read whole = Read.of(metadata, 0, null, null, nodes, false);
          for (final Read read : List.of(whole, whole.page(1, null))) {
            final String answer = stored.answer(read, true, 1, 2);
            final String first = "{\"sirix\":[{\"revisionNumber\":1,\"revision\":";
            final String second = "},{\"revisionNumber\":2,\"revision\":";
            final int split = answer.indexOf(second);
            assertEquals(first, answer.substring(0, first.length()));
            model.check(read, answer.substring(first.length(), split));
            model.check(read, answer.substring(split + second.length(), answer.length() - "}]}".length()));
          }
        }
      }
    }
  }

  /** A limit no document reaches limits nothing, however many bits it needs; nor does one below 1. */
  @ParameterizedTest
  @FieldSource("UNREACHED")
  void aLimitTheDocumentDoesNotReachLimitsNothing(final long limit) {
    final String document = "{\"a\":{\"b\":[1,2,{}]},\"c\":3}";
    final var model = new JsonReadModel(document);
    try (final var stored = new JsonReadFixture(directory.resolve("db"), document)) {
      for (final Metadata metadata : Metadata.values()) {
        for (final Read whole : List.of(Read.of(metadata, 0, limit, null, null, false),
            Read.of(metadata, 0, null, limit, null, false), Read.of(metadata, 0, null, null, limit, false),
            Read.of(metadata, 0, limit, limit, limit, false))) {
          for (final Read read : List.of(whole, whole.page(2, null))) {
            final String answer = stored.answer(read, true, 1);
            model.check(read, answer);
            assertEquals(stored.answer(withoutLimits(read), true, 1), answer);
          }
        }
      }
    }
  }

  private static Read withoutLimits(final Read read) {
    return new Read(read.withMetaData(), read.nodeId(), null, null, null, read.prettyPrint(), read.nextTopLevelNodes(),
        read.startNodeKey());
  }

  /** The envelope is indented like the rest of the answer, revision for revision. */
  @ParameterizedTest
  @FieldSource("DOCUMENTS")
  void anEnvelopeIsIndentedByItsDepth(final String document) {
    final var model = new JsonReadModel(document);
    try (final var stored = new JsonReadFixture(directory.resolve("db"), document)) {
      for (final Metadata metadata : Metadata.values()) {
        for (final Long level : LEVELS) {
          for (final long nodeId : model.keys()) {
            final Read read = Read.of(metadata, nodeId, level, null, null, true);
            // Revision 0 is empty and holds the document node only.
            JsonReadModel.checkLayout(nodeId == 0
                ? stored.answer(read, true, 0, 1, 2)
                : stored.answer(read, true, 1, 2));
          }
        }
      }
    }
  }

  /**
   * Twice the records make a pretty-printed answer about twice as long, also when each record holds
   * members that are empty or cut off by {@code maxLevel}.
   */
  @ParameterizedTest
  @EnumSource(Metadata.class)
  void aPrettyPrintedAnswerGrowsWithTheNumberOfRecords(final Metadata metadata) {
    for (final Long level : new Long[] {null, 2L}) {
      final long shorter = prettyPrintedLength(metadata, level, 250);
      final long longer = prettyPrintedLength(metadata, level, 500);
      // A tenth more than twice leaves room for the longer node keys of the later records.
      assertTrue(longer * 10 <= shorter * 21,
          "maxLevel " + level + ": 250 records take " + shorter + " characters, 500 take " + longer);
    }
  }

  private long prettyPrintedLength(final Metadata metadata, final Long maxLevel, final int records) {
    final String element = "{\"a\":{},\"b\":[],\"c\":{\"d\":1}}";
    final String document = "[" + String.join(",", Collections.nCopies(records, element)) + "]";
    try (final var stored = new JsonReadFixture(directory.resolve("db"), document)) {
      return stored.answer(Read.of(metadata, 0, maxLevel, null, null, true), true, 1).length();
    }
  }

  private static List<Read> combinations(final long nodeId) {
    final var reads = new ArrayList<Read>();
    for (final Metadata metadata : Metadata.values()) {
      for (final Long level : LEVELS) {
        for (final Long children : CHILDREN) {
          for (final Long nodes : NODES) {
            reads.add(Read.of(metadata, nodeId, level, children, nodes, false));
            reads.add(Read.of(metadata, nodeId, level, children, nodes, true));
          }
        }
      }
    }
    return reads;
  }

  /** The read itself, its first page of one record and the pages behind each child. */
  private static List<Read> withPages(final JsonReadModel model, final Read read) {
    final var reads = new ArrayList<>(List.of(read, read.page(1, null)));
    for (final long child : model.childrenOf(read.nodeId())) {
      reads.add(read.page(2, child));
    }
    return reads;
  }
}
