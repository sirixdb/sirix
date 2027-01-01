package io.sirix.axis.visitor;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-304 for the visitor that edits at random: it puts no element beside the root element. */
@Verifies("JAPI-304")
final class ModificationVisitorTest {

  /** The visitor edits at every one of so many visits. */
  private static final int VISITS = 1111;
  /** One of four edits is an insertion, so no insertion in all rounds has a chance below 1e-12. */
  private static final int ROUNDS = 100;

  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anElementIsInsertedBesideAnyNodeButTheRootElement(final boolean root) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final long rootKey = writer.insertElementAsFirstChild(new QNm("r")).getNodeKey();
        final long childKey = writer.insertElementAsFirstChild(new QNm("a")).getNodeKey();
        writer.commit();
        boolean inserted = false;
        for (int round = 0; round < ROUNDS; round++) {
          assertTrue(writer.moveTo(root
              ? rootKey
              : childKey));
          final ImmutableElement node = (ImmutableElement) writer.getNode();
          final ModificationVisitor visitor = new ModificationVisitor(writer, 0);
          for (int visit = 0; visit < VISITS; visit++) {
            assertNotNull(visitor.visit(node));
          }
          writer.moveToDocumentRoot();
          int elements = 0;
          for (boolean child = writer.moveToFirstChild(); child; child = writer.moveToRightSibling()) {
            elements += writer.getKind() == NodeKind.ELEMENT
                ? 1
                : 0;
          }
          assertTrue(elements <= 1);
          if (!root) {
            writer.moveToFirstChild();
            inserted |= writer.getName().equals(new QNm("testInsert"));
          }
          writer.rollback();
        }
        assertEquals(!root, inserted);
      }
    }
  }
}
