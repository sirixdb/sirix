package io.sirix.query.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.Bits;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.io.IOFun;
import io.brackit.query.function.json.Load;
import io.brackit.query.jdm.Function;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.ResourceAccessScope;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.StoreDatabasePaths;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.io.TempDirDeletionStrategy;

/**
 * REST-226: a query under a policy that refuses server files opens none; an embedded one opens any.
 */
@Verifies("REST-226")
final class ServerFileAccessTest {

  /** Some functions of the library leave a file open, and Windows deletes no open file. */
  @TempDir(deletionStrategy = TempDirDeletionStrategy.IgnoreFailures.class)
  Path directory;

  private static final class Refused extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private static final class NoFiles implements ResourceAccessScope.Policy {
    @Override
    public void checkDatabase(final Path database, final boolean write) {}

    @Override
    public void checkResource(final Path database, final String resource, final boolean write) {}

    @Override
    public void checkWrite() {}

    @Override
    public void checkServerFile() {
      throw new Refused();
    }
  }

  /** The path as a query writes it: a backslash starts an escape in an evaluated query. */
  private static String named(final Path file) {
    return file.toString().replace(File.separatorChar, '/');
  }

  private String run(final String query) {
    try (final BasicXmlDBStore nodes = BasicXmlDBStore.newBuilder().location(directory.resolve("data")).build();
        final BasicJsonDBStore items = BasicJsonDBStore.newBuilder().location(directory.resolve("data")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(nodes,
            items, SirixQueryContext.CommitStrategy.AUTO);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(nodes, items)) {
      final StringWriter output = new StringWriter();
      try (final StringSerializer serializer = new StringSerializer(new PrintWriter(output))) {
        serializer.serialize(new Query(chain, query).execute(context));
      }
      return output.toString();
    }
  }

  @Test
  void embeddedEvaluationAppliesThroughTheCallingContext() {
    run("jn:store('db','r','[1,2]')");
    run("bit:eval(\"delete json jn:doc('db','r')[0]\")");
    assertEquals("[2]", run("jn:doc('db','r')"));
    assertEquals("1 2 3", run("bit:eval('for $i in 1 to 3 return $i')"));
  }

  /**
   * A caller that takes the changes of an evaluated query into its own list decides when they are
   * applied.
   */
  @Test
  void aCallerThatDefersTheChangesOfAnEvaluatedQueryAppliesThemItself() {
    run("jn:store('db','r','[1,2]')");
    try (final BasicJsonDBStore items = BasicJsonDBStore.newBuilder().location(directory.resolve("data")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(items);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(items)) {
      context.deferEvaluationUpdates();
      new Query(chain, "bit:eval(\"delete json jn:doc('db','r')[0]\")").execute(context);
      assertEquals("[1,2]", run("jn:doc('db','r')"));
      context.applyUpdates();
      assertEquals("[2]", run("jn:doc('db','r')"));
    }
  }

  private static boolean refused(final Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof Refused) {
        return true;
      }
    }
    return false;
  }

  /**
   * A call for every overload of the functions that open what their arguments name, all naming
   * {@code file}: with the prefix, and without one, which finds a function of these namespaces too.
   */
  private static Set<String> callsNaming(final Path file) throws ClassNotFoundException {
    Class.forName(SirixCompileChain.class.getName());
    final Set<String> calls = new TreeSet<>();
    new Functions().getPredefinedFunctions().forEach((name, overloads) -> {
      final boolean opens = IOFun.IO_NSURI.equals(name.getNamespaceURI())
          || Set.of("load", "mkdir").contains(name.getLocalName()) && Bits.BIT_NSURI.equals(name.getNamespaceURI());
      for (final Function function : overloads) {
        final int arity = function.getSignature().getParams().length;
        // Sirix's own jn:load takes three arguments or more and reads content only on the server.
        if (opens || name.equals(Load.DEFAULT_NAME) && arity == 2) {
          final StringJoiner arguments = new StringJoiner(",", name.getLocalName() + "(", ")");
          for (final SequenceType parameter : function.getSignature().getParams()) {
            arguments.add(parameter.getItemType() == AtomicType.BOOL
                ? "false()"
                : "'" + named(file) + "'");
          }
          calls.add(name.getPrefix() + ":" + arguments);
          if (!IOFun.IO_NSURI.equals(name.getNamespaceURI()) && arity < 3) {
            calls.add(arguments.toString());
          }
        }
      }
    });
    return calls;
  }

  private void assertRefused(final String query) {
    final Throwable failure =
        assertThrows(RuntimeException.class, () -> ResourceAccessScope.where(new NoFiles()).run(() -> run(query)));
    assertTrue(refused(failure), () -> query + ": " + failure);
  }

  @Test
  void everyFunctionThatOpensAFileAsksThePolicyFirst() throws ClassNotFoundException {
    final Path target = directory.resolve("target");
    final Set<String> calls = callsNaming(target);
    assertTrue(calls.size() >= 12, calls::toString);
    calls.add("xn:serialize(<a/>,false(),'%s')".formatted(named(target)));
    for (final String call : calls) {
      assertRefused(call);
      assertRefused("bit:eval(\"%s\")".formatted(call));
      assertFalse(Files.exists(target), call);
    }
    ResourceAccessScope.where(new NoFiles()).run(() -> assertEquals("<a/>", run("xn:serialize(<a/>,false(),())")));
  }

  private String importing(final Path module) {
    return "import module namespace m = 'urn:m' at '%s'; m:answer()".formatted(module.toUri());
  }

  /** An import opens its location while the query is compiled, before any function runs. */
  @Test
  void anImportAsksThePolicyBeforeItOpensItsLocation() throws IOException {
    final Path module = Files.writeString(directory.resolve("module.xq"),
        "module namespace m = 'urn:m'; declare function m:answer() { 42 };");
    assertRefused(importing(module));
    assertRefused("bit:eval(\"%s\")".formatted(importing(module)));
    assertRefused("sdb:explain(\"%s\")".formatted(importing(module)));
    assertRefused(importing(directory.resolve("missing.xq")));

    assertEquals("42", run(importing(module)));
    assertEquals("42", run("bit:eval(\"%s\")".formatted(importing(module))));
  }

  /** A document type declaration can name files, so the declaration is what decides. */
  @Test
  void aParsedDocumentThatDeclaresItsTypeAsksThePolicy() throws IOException {
    final Path subset = Files.writeString(directory.resolve("subset.dtd"), "<!ATTLIST a from CDATA 'subset'>");
    final String declaring = "bit:parse('<!DOCTYPE a SYSTEM \"%s\"><a/>')".formatted(subset.toUri());
    assertRefused(declaring);
    assertRefused("bit:eval(\"%s\")".formatted(declaring.replace("\"", "\"\"")));
    assertRefused("bit:parse('<!DOCTYPE a><a/>')");
    ResourceAccessScope.where(new NoFiles()).run(() -> {
      assertEquals("<a>b</a>", run("bit:parse('<a>b</a>')"));
      assertEquals("", run("bit:parse(())"));
    });

    // Without a policy the parser still opens nothing that the document names (JAPI-320); what the document
    // declares itself is applied.
    final Throwable unread = assertThrows(QueryException.class, () -> run(declaring));
    assertFalse(refused(unread));
    assertTrue(unread.getMessage().contains("has an external subset"), unread.getMessage());
    assertEquals("<a from=\"own\"/>", run("bit:parse('<!DOCTYPE a [<!ATTLIST a from CDATA \"own\">]><a/>')"));
  }

  /** An evaluated query reads the stores of the query that evaluates it, and nothing else by name. */
  @Test
  void anEvaluatedQueryReadsTheStoresOfItsCaller() throws IOException {
    final Path document = Files.writeString(directory.resolve("document.json"), "[1]");
    run("jn:store('db','r','[42]')");
    final List<String> names = new ArrayList<>(List.of(named(document)));
    if (File.separatorChar == '/') {
      names.add(document.toUri().toString()); // Windows allows no colon in the name of a directory.
    }
    for (final String name : names) {
      final String lookup = "jn:exists-database('%s')".formatted(name);
      assertEquals("false", run("bit:eval(\"%s\")".formatted(lookup)), name);
    }
    ResourceAccessScope.where(new NoFiles()).run(() -> assertEquals("42", run("bit:eval(\"jn:doc('db','r')[0]\")")));
    final Throwable failure = assertThrows(QueryException.class, () -> run("bit:eval(())"));
    assertFalse(refused(failure));
  }

  /**
   * A name that leads out of the store is a directory of the server, whichever store function gets
   * it.
   */
  @Test
  void aDatabaseNameThatLeadsOutOfTheStoreAsksThePolicy() {
    final Path outside = directory.resolve("outside");
    for (final String name : List.of(named(outside), "../outside", "db/../../outside", "db/../other")) {
      for (final String query : List.of("jn:doc('%s','r')", "jn:exists-database('%s')", "jn:store('%s','r','[1]')",
          "xn:doc('%s','r')", "xn:store('%s','r',<a/>)", "bit:create('%s')", "bit:drop('%s')", "doc('%s')")) {
        assertRefused(query.formatted(name));
        assertFalse(Files.exists(outside), query);
      }
    }
    ResourceAccessScope.where(new NoFiles()).run(() -> {
      run("jn:store('tenant..a/db','r','[1]')");
      assertEquals("1", run("jn:doc('tenant..a/db','r')[0]"));
      assertEquals("1", run("jn:doc('%s','r')[0]".formatted(named(directory.resolve("data/tenant..a/db")))));
    });

    run("jn:store('%s','r','[1]')".formatted(named(outside)));
    assertEquals("1", run("jn:doc('../outside','r')[0]"));
  }

  /** Only what the name adds decides: where the operator put the store is not the query's doing. */
  @Test
  void aStoreBelowAParentDirectoryKeepsItsNames() {
    final Path location = directory.resolve("elsewhere/../data");
    ResourceAccessScope.where(new NoFiles()).run(() -> {
      assertEquals(location.resolve("a..b"), StoreDatabasePaths.directoryOf(location, "a..b"));
      assertThrows(Refused.class, () -> StoreDatabasePaths.directoryOf(location, "db/.."));
    });
  }

  @Test
  void anEmbeddedCallerOpensFilesAsBefore() throws IOException {
    final Path target = directory.resolve("target");
    assertEquals("1", run("io:write('%s','written')".formatted(target.toUri())));
    assertEquals("written", Files.readString(target));
    assertEquals("written", run("io:read('%s')".formatted(target.toUri())));
    assertEquals("true", run("bit:mkdir('%s')".formatted(named(directory.resolve("made")))));
    assertTrue(Files.isDirectory(directory.resolve("made")));
    final Path source = Files.writeString(directory.resolve("source.xml"), "<source/>");
    run("bit:load('loaded','%s')".formatted(source.toUri()));
    assertTrue(Files.isDirectory(directory.resolve("data/loaded")));
  }

  @Test
  void onlyFunctionsThatOpenFilesAreGuarded() {
    final Map<QNm, Function[]> functions = new HashMap<>();
    for (final QNm name : List.of(new QNm(IOFun.IO_NSURI, "io", "added-later"), new QNm(Bits.BIT_NSURI, "bit", "load"),
        new QNm(Bits.BIT_NSURI, "bit", "len"), new QNm("urn:other", "other", "load"))) {
      functions.put(name, new Function[] {answering(name, 0), answering(name, 1)});
    }
    ServerFileAccess.guard(functions);
    functions.forEach((name, overloads) -> {
      final boolean opensFiles = name.getLocalName().equals("added-later")
          || name.getNamespaceURI().equals(Bits.BIT_NSURI) && name.getLocalName().equals("load");
      for (int arity = 0; arity < overloads.length; arity++) {
        final Function function = overloads[arity];
        final Sequence[] arguments = new Sequence[arity];
        assertEquals(name, function.getName());
        assertEquals(arity, function.getSignature().getParams().length);
        assertEquals(new Int32(arity), function.execute(null, null, arguments), "without a policy");
        if (opensFiles) {
          assertThrows(Refused.class,
              () -> ResourceAccessScope.where(new NoFiles()).run(() -> function.execute(null, null, arguments)),
              name::toString);
        } else {
          ResourceAccessScope.where(new NoFiles())
                             .run(() -> assertEquals(new Int32(arguments.length),
                                 function.execute(null, null, arguments)));
        }
      }
    });
  }

  /** A guarded parser still parses; only the declaration makes it ask, and only under a policy. */
  @Test
  void aGuardedParserAsksForADeclarationOnly() {
    final QNm parse = new QNm(Bits.BIT_NSURI, Bits.BIT_PREFIX, "parse");
    final Map<QNm, Function[]> functions = new HashMap<>();
    functions.put(parse, new Function[] {answering(parse, 1)});
    ServerFileAccess.guard(functions);
    final Function guarded = functions.get(parse)[0];
    final Sequence[] plain = {new Str("<a/>")};
    final Sequence[] declaring = {new Str("<!DOCTYPE a><a/>")};
    ResourceAccessScope.where(new NoFiles()).run(() -> {
      assertEquals(new Int32(1), guarded.execute(null, null, plain));
      assertThrows(Refused.class, () -> guarded.execute(null, null, declaring));
    });
    assertEquals(new Int32(1), guarded.execute(null, null, declaring));
  }

  private static Function answering(final QNm name, final int arity) {
    final SequenceType[] parameters = new SequenceType[arity];
    Arrays.fill(parameters, SequenceType.ITEM_SEQUENCE);
    return new AbstractFunction(name, new Signature(SequenceType.ITEM_SEQUENCE, parameters), true) {
      @Override
      public Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
        return new Int32(arguments.length);
      }
    };
  }

  @Test
  void neitherStoreMakesADirectoryUnderSuchAPolicy() {
    final String made = directory.resolve("made").toString();
    try (final BasicXmlDBStore nodes = BasicXmlDBStore.newBuilder().location(directory.resolve("data")).build();
        final BasicJsonDBStore items = BasicJsonDBStore.newBuilder().location(directory.resolve("data")).build()) {
      ResourceAccessScope.where(new NoFiles()).run(() -> {
        assertThrows(Refused.class, () -> nodes.makeDir(made));
        assertThrows(Refused.class, () -> items.makeDir(made));
      });
      assertFalse(Files.exists(Path.of(made)));
      items.makeDir(made);
      assertTrue(Files.isDirectory(Path.of(made)));
    }
  }
}
