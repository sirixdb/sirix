package io.sirix.query.node;

import io.brackit.query.Query;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-304 as an invariant of queries: whatever comments and processing instructions stand before
 * and after the root element, replacing it by any element changes that one child of the document
 * node and nothing else, and an element beside it is refused before and after the replacement.
 */
@Verifies("JAPI-304")
class XmlRootReplacementPropertyTest {

  private static final String ROOT = "xn:doc('db','r')/*";

  @Property(tries = 60)
  void replacingTheRootElementKeepsItsNeighbours(@ForAll("miscellaneous") @Size(max = 3) final List<String> before,
      @ForAll("miscellaneous") @Size(max = 3) final List<String> after, @ForAll("element") final String oldRoot,
      @ForAll("elements") @Size(min = 1, max = 3) final List<String> newRoots) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-root-replacement");
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      run(store, chain, "xn:store('db','r'," + oldRoot + ")");
      for (final String node : before) {
        run(store, chain, "insert node " + node + " before " + ROOT);
      }
      for (final String node : after.reversed()) {
        run(store, chain, "insert node " + node + " after " + ROOT);
      }
      final String leading = String.join("", before);
      final String trailing = String.join("", after);
      int revision = session(store).getMostRecentRevisionNumber();
      String document = leading + oldRoot + trailing;
      assertEquals(document, XmlStoredDocument.text(session(store), revision));

      for (final String newRoot : newRoots) {
        final List<Long> keys = XmlStoredDocument.childKeys(session(store));
        run(store, chain, "replace node " + ROOT + " with " + newRoot);

        assertEquals(document, XmlStoredDocument.text(session(store), revision), "the replaced revision is unchanged");
        document = leading + newRoot + trailing;
        assertEquals(++revision, session(store).getMostRecentRevisionNumber());
        assertEquals(document, XmlStoredDocument.text(session(store), revision));
        final List<Long> replaced = XmlStoredDocument.childKeys(session(store));
        keys.remove(before.size());
        replaced.remove(before.size());
        assertEquals(keys, replaced, "the neighbours are the same nodes");

        for (final String place : List.of("before", "after")) {
          assertThrows(IllegalStateException.class,
              () -> run(store, chain, "insert node <second/> " + place + " " + ROOT));
        }
        assertEquals(revision, session(store).getMostRecentRevisionNumber());
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  @Provide
  Arbitrary<List<String>> miscellaneous() {
    return Arbitraries.of("<!--c-->", "<!--another-->", "<?p x?>", "<?q y?>").list();
  }

  @Provide
  Arbitrary<String> element() {
    return Arbitraries.of("<r/>", "<s/>", "<s k=\"v\"/>", "<r>text</r>", "<r><a/><!--in--><b>t</b></r>",
        "<s><r><r/></r></s>");
  }

  @Provide
  Arbitrary<List<String>> elements() {
    return element().list();
  }

  /** A query's end closes the sessions of its store, so each read asks for one. */
  private static XmlResourceSession session(final BasicXmlDBStore store) {
    return store.lookup("db").getDatabase().beginResourceSession("r");
  }

  private static void run(final BasicXmlDBStore store, final SirixCompileChain chain, final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }
}
