package io.sirix.query.function.sdb.trx;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.api.ResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** VER-209 through the query functions: an updating query without a message leaves none. */
final class CommitMessageFunctionTest {
  private static final List<String> EXPECTED = List.of("first", "-", "-", "fourth", "-");

  @TempDir
  Path directory;

  @Test
  @Verifies("VER-209")
  void jsonUpdatesWithoutAMessageHaveNone() {
    final String document = "jn:doc('db','r')";
    json("jn:store('db','r','{\"a\":1}',{\"commitMessage\":\"first\"})");
    json("replace json value of " + document + ".a with 2");
    json("replace json value of " + document + ".a with 3");
    json("sdb:commit(" + document + ", 'fourth')");
    json("sdb:commit(" + document + ")");

    try (final var database = Databases.openJsonDatabase(directory.resolve("db"));
        final var session = database.beginResourceSession("r")) {
      assertEquals(EXPECTED, messages(session));
    }
  }

  @Test
  @Verifies("VER-209")
  void xmlUpdatesWithoutAMessageHaveNone() {
    final String document = "xn:doc('db','r')";
    xml("xn:store('db','r',<a><b/></a>,'first')");
    xml("insert nodes <c/> into " + document + "/a");
    xml("delete nodes " + document + "/a/b");
    xml("sdb:commit(" + document + ", 'fourth')");
    xml("sdb:commit(" + document + ")");

    try (final var database = Databases.openXmlDatabase(directory.resolve("db"));
        final var session = database.beginResourceSession("r")) {
      assertEquals(EXPECTED, messages(session));
    }
  }

  private static List<String> messages(final ResourceSession<?, ?> session) {
    final var messages = new ArrayList<String>();
    for (final var revision : session.getHistory()) {
      messages.addFirst(revision.getCommitMessage().orElse("-"));
    }
    return messages;
  }

  private void json(final String query) {
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build();
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).serialize(context, new PrintWriter(new StringWriter()));
    }
  }

  private void xml(final String query) {
    try (final var store = BasicXmlDBStore.newBuilder().location(directory).build();
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, query).serialize(context, new PrintWriter(new StringWriter()));
    }
  }
}
