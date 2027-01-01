/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.sdb.trx;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.Query;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** {@code sdb:path} of nodes of an XML document, and in a context that is not SirixDB's own. */
@Verifies("QRY-931")
final class GetPathNodeStoreTest {

  private static final SequenceType ITEM = new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrOne);
  private static final GetPath PATH = new GetPath(GetPath.GET_PATH, new Signature(ITEM, ITEM));

  @TempDir
  Path directory;

  private static Sequence path(final StructuredDBItem<?> item) {
    return PATH.execute(null, new BrackitQueryContext(), new Sequence[] {item});
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisplayName("an element answers with its path, and with nothing in a resource without a path summary")
  void anElementNamesItsPath(final boolean pathSummary) throws Exception {
    try (BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory.resolve("xml")).buildPathSummary(pathSummary).build()) {
      final XmlDBNode root =
          store.create("data", new DocumentParser("<a><b><c/></b></a>")).getDocument(1).getFirstChild();
      final XmlDBNode inner = root.getFirstChild().getFirstChild();
      if (pathSummary) {
        assertEquals(new Str("/a"), path(root));
        assertEquals(new Str("/a/b/c"), path(inner));
      } else {
        assertNull(path(root));
        assertNull(path(inner));
      }
    }
  }

  @Test
  @DisplayName("a JSON item answers in any query context")
  void aJsonItemInAnotherContext() throws Exception {
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','[{\"a\":1},{\"a\":[2,{}]}]')").evaluate(context);
      final Sequence item = new Query(chain, "jn:doc('db','r')[1].a[1]").execute(context);
      assertEquals(new Str("/[1]/a/[1]"), path((StructuredDBItem<?>) item));
      assertEquals(new Str("/[1]/a/[1]"), new Query(chain, "sdb:path(jn:doc('db','r')[1].a[1])").execute(context));
    }
  }
}
