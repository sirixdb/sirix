/*
 * Copyright (c) 2022, SirixDB
 * <p>
 * All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 * * Redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer.
 * * Redistributions in binary form must reproduce the above copyright
 * notice, this list of conditions and the following disclaimer in the
 * documentation and/or other materials provided with the distribution.
 * * Neither the name of the <organization> nor the
 * names of its contributors may be used to endorse or promote products
 * derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.query;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.util.serialize.Serializer;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.json.JsonDBArraySlice;
import io.sirix.query.json.JsonDBItem;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.serialize.StringValue;
import org.jspecify.annotations.Nullable;

import java.io.StringWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * @author Johannes Lichtenberger <a href="mailto:lichtenberger.johannes@gmail.com">mail</a>
 */
public final class JsonDBSerializer implements Serializer, AutoCloseable {

  private final Appendable out;

  private final boolean prettyPrint;

  private final boolean includeNodeIdentity;

  private boolean first;

  private @Nullable ColumnarJsonWriter columnarWriter;

  private final Set<JsonNodeReadOnlyTrx> trxSet;

  private final DocumentValues documents = new DocumentValues();

  public JsonDBSerializer(final Appendable out, final boolean prettyPrint) {
    this(out, prettyPrint, false);
  }

  public JsonDBSerializer(final Appendable out, final boolean prettyPrint, final boolean includeNodeIdentity) {
    this.out = requireNonNull(out);
    this.prettyPrint = prettyPrint;
    this.includeNodeIdentity = includeNodeIdentity;
    first = true;
    trxSet = new HashSet<>();
  }

  @Override
  public void serialize(final Sequence sequence) {
    try {
      if (first) {
        first = false;
        out.append("{\"rest\":[");
      } else {
        out.append(",");
      }

      if (sequence != null) {
        Item item = null;
        Iter it;
        if (sequence instanceof Array || sequence instanceof Object) {
          item = (Item) sequence;
          it = null;
        } else {
          it = sequence.iterate();
        }

        try {
          if (item == null) {
            item = it.next();
          }
          serializeItems(item, it);
        } finally {
          try {
            if (columnarWriter != null) {
              columnarWriter.drain();
            }
          } finally {
            if (it != null) {
              it.close();
            }
          }
        }

      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }


  private void serializeItems(@Nullable Item item, final @Nullable Iter it) throws IOException {
    while (item != null) {
      if (columnarWriter == null && ColumnarJsonWriter.isBatchRecord(item)) {
        columnarWriter = new ColumnarJsonWriter(out);
      }
      if (columnarWriter != null && columnarWriter.record(item)) {
        item = advanceBatch(columnarWriter, it);
      } else {
        serializeItem(item);
        item = printCommaIfNextItemExists(it);
      }
    }
  }

  private static @Nullable Item advanceBatch(final ColumnarJsonWriter writer, final @Nullable Iter it)
      throws IOException {
    final Item item = it == null
        ? null
        : it.next();
    if (item != null) {
      writer.append(',');
    }
    if (item == null || !ColumnarJsonWriter.isBatchRecord(item)) {
      writer.drain();
    }
    return item;
  }

  private void serializeItem(final Item item) throws IOException {
    if (item instanceof StructuredDBItem<?> node && node.getTrxUnpositioned() instanceof JsonNodeReadOnlyTrx trx) {
      trxSet.add(trx);

      var serializerBuilder =
          new JsonSerializer.Builder(trx.getResourceSession(), out, trx.getRevisionNumber()).serializeTimestamp(true)
                                                                                            .isXQueryResultSequence();
      if (includeNodeIdentity && item instanceof JsonDBItem jsonNode && !(item instanceof JsonDBArraySlice)) {
        serializerBuilder.withQueryResultNodeIdentity(jsonNode.getCollection().getDatabase().getName());
      }
      if (prettyPrint) {
        serializerBuilder.prettyPrint().withInitialIndent();
      }
      final JsonSerializer serializer = serializerBuilder.startNodeKey(node.getNodeKey()).build();
      serializer.call();
    } else if (item instanceof Atomic) {
      if (((Atomic) item).type() == Type.STR) {
        // Escape the string value — a computed/literal string containing a quote or a
        // control character would otherwise produce invalid JSON.
        out.append("\"").append(StringValue.escape(item.toString())).append("\"");
      } else {
        out.append(item.toString());
      }
    } else if ((item instanceof Array) || (item instanceof Object)) {
      if (columnarWriter != null) {
        columnarWriter.drain();
      }
      try (final var out = new StringWriter(); final var printWriter = new PrintWriter(out)) {
        new StringSerializer(printWriter).serialize(documents.of(item));
        this.out.append(out.toString());
      }
    } else {
      // Every iteration must advance or fail: XML nodes and function items cannot be JSON values.
      throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
          "Cannot serialize this item as JSON. Use application/xml for XML results.");
    }
  }


  private Item printCommaIfNextItemExists(Iter it) throws IOException {
    Item item = null;
    if (it != null) {
      item = it.next();

      if (item != null) {
        out.append(",");
      }
    }
    return item;
  }

  @Override
  public void close() {
    try {
      if (first) {
        serialize(null);
      }
      out.append("]}");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }

    trxSet.forEach(JsonNodeReadOnlyTrx::close);
  }
}
