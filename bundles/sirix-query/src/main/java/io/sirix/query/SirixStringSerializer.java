package io.sirix.query;

import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.sequence.AbstractSequence;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.util.serialize.StringSerializer;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.util.Objects;

/**
 * Brackit-compatible output with batched columnar and computed primitive records. Recognizing
 * record items also works through Brackit's execution-scoped sequence wrapper, without unwrapping
 * or losing its scope. Nodes are written with the content they have (JAPI-319).
 */
public final class SirixStringSerializer extends StringSerializer {
  private final PrintWriter out;
  private final DocumentValues documents = new DocumentValues();
  private @Nullable ColumnarJsonWriter columnarWriter;

  public SirixStringSerializer(final PrintWriter out) {
    super(Objects.requireNonNull(out));
    this.out = out;
  }

  public SirixStringSerializer(final PrintStream out) {
    this(new PrintWriter(Objects.requireNonNull(out), false, out.charset()));
  }

  @Override
  public void serialize(final @Nullable Sequence sequence) {
    if (sequence instanceof final Node<?> node) {
      try {
        printer().print(node);
      } finally {
        out.flush();
      }
      return;
    }
    if (sequence == null) {
      super.serialize(null);
      return;
    }
    if (sequence instanceof final Item item
        && (!(item instanceof ColumnarRecordSequence.RowRecord record) || !record.isBatchWritable())) {
      super.serialize(documents.of(item));
      return;
    }
    if (isFormat()) {
      try (final Iter iterator = sequence.iterate()) {
        serialize(iterator.next(), iterator);
      }
      return;
    }
    boolean delegated = false;
    try (final Iter iterator = sequence.iterate()) {
      final Item head = iterator.next();
      if (!ColumnarJsonWriter.isBatchRecord(head)) {
        delegated = true;
        serialize(head, iterator);
        return;
      }
      if (columnarWriter == null) {
        columnarWriter = new ColumnarJsonWriter(out);
      }
      try (final ColumnarJsonWriter buffer = columnarWriter) {
        boolean first = true;
        for (Item item = head; item != null; item = iterator.next()) {
          if (!first && !(item instanceof Node<?>)) {
            buffer.append(' ');
          }
          if (!buffer.record(item)) {
            buffer.drain();
            delegated = true;
            serialize(item, iterator);
            return;
          }
          first = false;
        }
      }
    } catch (final IOException exception) {
      throw new UncheckedIOException(exception);
    } finally {
      if (!delegated) {
        out.flush();
      }
    }
  }

  private XmlNodePrinter printer() {
    return new XmlNodePrinter(out, isFormat()
        ? getIndent()
        : null);
  }

  /**
   * Writes {@code head} and what follows it: the nodes here, each run of other items as Brackit does.
   */
  private void serialize(final @Nullable Item head, final Iter iterator) {
    XmlNodePrinter printer = null;
    boolean flushed = false;
    Item item = head;
    try {
      while (item != null) {
        if (item instanceof final Node<?> node) {
          if (printer == null) {
            printer = printer();
          }
          flushed = false;
          printer.print(node);
          item = iterator.next();
        } else {
          final OtherItems others = new OtherItems(item, iterator, documents);
          super.serialize(others);
          flushed = true; // Brackit flushes what it wrote
          item = others.node;
        }
      }
    } finally {
      if (!flushed) {
        out.flush();
      }
    }
  }

  /** The items up to the next node, which it keeps, as they are printed. It can be read once. */
  private static final class OtherItems extends AbstractSequence {

    private final Item head;

    private final Iter iterator;

    private final DocumentValues documents;

    private @Nullable Item node;

    private OtherItems(final Item head, final Iter iterator, final DocumentValues documents) {
      this.documents = documents;
      this.head = head;
      this.iterator = iterator;
    }

    @Override
    public Iter iterate() {
      return new BaseIter() {
        private boolean pending = true;

        @Override
        public @Nullable Item next() {
          if (pending) {
            pending = false;
            return documents.of(head);
          }
          if (node != null) {
            return null;
          }
          final Item item = iterator.next();
          if (item instanceof Node<?>) {
            node = item;
            return null;
          }
          return item == null
              ? null
              : documents.of(item);
        }

        @Override
        public void close() {}
      };
    }
  }
}
