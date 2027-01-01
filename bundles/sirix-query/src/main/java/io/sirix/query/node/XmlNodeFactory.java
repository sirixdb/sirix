package io.sirix.query.node;

import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.NodeCollection;
import io.brackit.query.node.d2linked.D2Node;
import io.brackit.query.node.d2linked.D2NodeFactory;
import io.brackit.query.node.parser.NodeSubtreeParser;

/**
 * Makes the nodes of a query that are in no store. It reads a document as a store does
 * ({@link XmlDocumentParser}), so {@code bit:parse} gives the nodes a load would store: what a
 * document type definition decides has one interpretation (JAPI-320).
 */
public final class XmlNodeFactory extends D2NodeFactory {

  @Override
  public D2Node build(final NodeSubtreeParser parser) {
    return super.build(XmlDocumentParser.of(parser));
  }

  @Override
  public NodeCollection<D2Node> collection(final String name, final NodeSubtreeParser parser) {
    return super.collection(name, XmlDocumentParser.of(parser));
  }

  @Override
  public NodeCollection<D2Node> collection(final String name, final Stream<NodeSubtreeParser> parsers) {
    return super.collection(name, new Stream<>() {
      @Override
      public NodeSubtreeParser next() {
        return XmlDocumentParser.of(parsers.next());
      }

      @Override
      public void close() {
        parsers.close();
      }
    });
  }
}
