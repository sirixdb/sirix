package io.sirix.query.function.xml.index.scan;

import io.sirix.query.node.XmlDBNode;
import io.sirix.query.stream.node.SirixNodeKeyStream;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.Stream;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.sequence.LazySequence;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;

import java.util.Iterator;
import java.util.function.Supplier;

public abstract class AbstractScanIndex extends AbstractFunction {
  public AbstractScanIndex(QNm name, Signature signature, boolean isBuiltIn) {
    super(name, signature, isBuiltIn);
  }

  /**
   * The items an index scan finds.
   *
   * @param doc an item of the revision that is scanned
   * @param index opens the index; an iterator is used up by one pass, so that each pass over the
   *        sequence opens its own (QRY-930)
   * @return the items, in the order of the index
   */
  public Sequence getSequence(final XmlDBNode doc, final Supplier<Iterator<NodeReferences>> index) {
    return new LazySequence() {
      @Override
      public Iter iterate() {
        return new BaseIter() {
          Stream<?> s;

          @Override
          public Item next() {
            if (s == null) {
              s = new SirixNodeKeyStream(index.get(), doc.getCollection(), doc.getTrx());
            }
            return (Item) s.next();
          }

          @Override
          public void close() {
            if (s != null) {
              s.close();
            }
          }
        };
      }
    };
  }
}
