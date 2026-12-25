package io.sirix.service.json.serialize;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.service.json.serialize.JsonReadModel.Metadata;
import io.sirix.service.json.serialize.JsonReadModel.Read;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/** Random documents, rich in empty containers, each with random reads of its nodes (REST-224). */
public final class JsonReadArbitraries {
  private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
  private static final int READS = 15;

  /** A document and reads that address nodes it has. */
  public record Case(String document, List<Read> reads) {
  }

  private JsonReadArbitraries() {}

  /** @return documents with their reads; a shrunk failure keeps one read */
  public static Arbitrary<Case> cases() {
    return value(3).map(JsonNode::toString).flatMap(document -> {
      final var model = new JsonReadModel(document);
      return reads(model).list().ofMinSize(1).ofMaxSize(READS).map(reads -> new Case(document, reads));
    });
  }

  private static Arbitrary<Read> reads(final JsonReadModel model) {
    return Arbitraries.longs().between(0, model.size()).flatMap(nodeId -> {
      final var cursors = new ArrayList<>(model.childrenOf(nodeId));
      cursors.add(nodeId);
      return Combinators.combine(Arbitraries.of(Metadata.class), limit(5), limit(4), limit(12),
          Arbitraries.of(true, false), Arbitraries.integers().between(1, 3).injectNull(0.5),
          Arbitraries.of(cursors).injectNull(0.4))
                        .as((metadata, level, children, nodes, pretty, records, cursor) -> new Read(metadata, nodeId,
                            level, children, nodes, pretty, records, records == null
                                ? null
                                : cursor));
    });
  }

  /**
   * A limit, sometimes absent, below 1 or beyond every document, which limits nothing. Some of the
   * unreached ones end in the bits of a small limit.
   */
  private static Arbitrary<Long> limit(final long greatest) {
    final Arbitrary<Long> small = Arbitraries.longs().between(-1, greatest);
    return Arbitraries.frequencyOf(Tuple.of(9, small), Tuple.of(1, small.map(limit -> limit + (1L << 32))))
                      .injectNull(0.4);
  }

  private static Arbitrary<JsonNode> value(final int depth) {
    final Arbitrary<JsonNode> scalars = Arbitraries.oneOf(text().map(JSON::textNode),
        Arbitraries.integers().map(JSON::numberNode),
        Arbitraries.of("-2.5", "123456789012345678901234567890", "0.125").map(BigDecimal::new).map(JSON::numberNode),
        Arbitraries.of(true, false).map(JSON::booleanNode), Arbitraries.of(JSON.nullNode()));
    final Arbitrary<JsonNode> empties = Arbitraries.of(0, 1)
                                                   .map(kind -> kind == 0
                                                       ? JSON.objectNode()
                                                       : JSON.arrayNode());
    if (depth == 0) {
      return Arbitraries.oneOf(scalars, empties);
    }
    final Arbitrary<JsonNode> children = Arbitraries.lazy(() -> value(depth - 1));
    final Arbitrary<JsonNode> arrays = children.list().ofMaxSize(3).map(elements -> JSON.arrayNode().addAll(elements));
    final Arbitrary<JsonNode> objects = Arbitraries.maps(text(), children).ofMaxSize(3).map(members -> {
      final ObjectNode object = JSON.objectNode();
      object.setAll(members);
      return object;
    });
    return Arbitraries.frequencyOf(
        List.of(Tuple.of(2, scalars), Tuple.of(2, empties), Tuple.of(3, arrays), Tuple.of(4, objects)));
  }

  /** Names and strings: short, and with the characters JSON escapes. */
  private static Arbitrary<String> text() {
    return Arbitraries.strings().withChars("ab{}[]:,\"\\\n é水").ofMaxLength(4);
  }
}
