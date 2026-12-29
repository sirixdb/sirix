package io.sirix.index.path.summary;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911: a name whose last member goes away and comes back gets a path class again, also when an
 * automatic commit made the transaction read the path summary's records anew in between.
 */
@Verifies("TXN-911")
final class PathClassLookupAfterCommitTest {

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, mode = EnumSource.Mode.EXCLUDE, names = "CLOSE")
  void aReplacedMemberKeepsItsNameAfterAnAutomaticCommit(final AfterCommitState afterCommit) {
    final Path database = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("resource").buildPathSummary(true).build());
      try (final JsonResourceSession session = db.beginResourceSession("resource");
          final JsonNodeTrx wtx = session.beginNodeTrx(6, afterCommit)) {
        wtx.insertObjectAsFirstChild();
        final long object = wtx.getNodeKey();
        final String[] names = {"first", "second", "third"};
        final long[] members = new long[names.length];
        for (int i = 0; i < names.length; i++) {
          wtx.moveTo(object);
          wtx.insertObjectRecordAsLastChild(names[i], new StringValue("value"));
          members[i] = wtx.getNodeKey();
        }
        // Enough changes for more than one automatic commit, none of which touches a path class.
        for (int i = 0; i < 12; i++) {
          wtx.moveTo(members[0]);
          wtx.setStringValue("value" + i);
        }
        for (final long member : members) {
          wtx.moveTo(member);
          wtx.replaceObjectRecordValue(new ArrayValue());
        }
        wtx.moveTo(object);
        assertTrue(wtx.moveToFirstChild());
        for (final String name : names) {
          assertEquals(NodeKind.OBJECT_NAMED_ARRAY, wtx.getKind());
          assertEquals(name, wtx.getName().getLocalName());
          wtx.moveToRightSibling();
        }
        wtx.commit();
      }
    }
  }
}
