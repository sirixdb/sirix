package io.sirix.query.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.brackit.query.Query;
import io.brackit.query.compiler.Bits;
import io.brackit.query.function.io.IOFun;
import io.brackit.query.function.json.JSONFun;
import io.sirix.query.function.xml.XMLFun;
import io.brackit.query.jdm.Function;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.NodeType;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.ResourceAccessScope;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.json.JsonDBStore;
import java.lang.reflect.Proxy;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.HashSet;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.io.TempDirDeletionStrategy;

/** REST-226: execute the registered function surface against disposable local boundaries. */
@Verifies("REST-226")
final class QueryLibraryFileAccessTest {
  private static final String MARKER = "query-file-marker-823719";
  /** Some functions of the library leave a file open, and Windows deletes no open file. */
  @TempDir(deletionStrategy = TempDirDeletionStrategy.IgnoreFailures.class)
  Path directory;

  private static final class NoFiles implements ResourceAccessScope.Policy {
    @Override
    public void checkDatabase(final Path database, final boolean write) {}

    @Override
    public void checkResource(final Path database, final String resource, final boolean write) {}

    @Override
    public void checkWrite() {}

    @Override
    public void checkServerFile() {
      throw new IllegalStateException("Server files refused");
    }
  }

  private static void initializeLibrary() throws Exception {
    Class.forName(SirixCompileChain.class.getName());
    final Path source = Path.of(Query.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    try (final JarFile library = new JarFile(source.toFile())) {
      for (final String name : library.stream()
                                      .map(entry -> entry.getName())
                                      .filter(name -> name.startsWith("io/brackit/query/") && name.endsWith(".class"))
                                      .toList()) {
        Class.forName(name.substring(0, name.length() - 6).replace('/', '.'));
      }
    }
  }

  private static String argument(final SequenceType parameter, final String name) {
    if (parameter.getItemType() == AtomicType.BOOL) {
      return "false()";
    }
    if (parameter.getItemType() == AtomicType.INR || parameter.getItemType() == AtomicType.INT) {
      return "0";
    }
    if (parameter.getItemType() instanceof NodeType) {
      return "<a/>";
    }
    return "'" + name.replace("'", "''") + "'";
  }

  private record Call(String identity, String query) {
  }

  private static List<Call> calls(final String name) {
    final List<Call> calls = new ArrayList<>();
    new Functions().getPredefinedFunctions().forEach((function, overloads) -> {
      for (final Function overload : overloads) {
        final SequenceType[] parameters = overload.getSignature().getParams();
        final String[] arguments = new String[parameters.length];
        for (int i = 0; i < arguments.length; i++) {
          arguments[i] = argument(parameters[i], name);
        }
        calls.add(new Call(function.getNamespaceURI() + "#" + function.getLocalName(),
            "declare namespace sweep='" + function.getNamespaceURI() + "'; sweep:" + function.getLocalName() + "("
                + String.join(",", arguments) + ")"));
      }
    });
    return calls;
  }

  private static <T> T contentOnly(final Class<T> type, final T store) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type, ContentOnlyStore.class},
        (proxy, method, arguments) -> method.invoke(store, arguments)));
  }

  private String execute(final String query) {
    SirixFiles.recursiveRemove(directory.resolve("data"));
    try (
        final var nodes =
            contentOnly(XmlDBStore.class, BasicXmlDBStore.newBuilder().location(directory.resolve("data")).build());
        final var items =
            contentOnly(JsonDBStore.class, BasicJsonDBStore.newBuilder().location(directory.resolve("data")).build());
        final var context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(nodes, items,
            SirixQueryContext.CommitStrategy.AUTO);
        final var chain = SirixCompileChain.createWithNodeAndJsonStore(nodes, items)) {
      final StringWriter output = new StringWriter();
      final Sequence result = new Query(chain, query).execute(context);
      if (result != null) {
        try (final Iter iterator = result.iterate();
            final var serializer = new StringSerializer(new PrintWriter(output))) {
          for (int i = 0; i < 128; i++) {
            final Item item = iterator.next();
            if (item == null)
              break;
            serializer.serialize(item);
          }
        }
      }
      return output.toString();
    } catch (final RuntimeException failure) {
      return "";
    }
  }

  private static Map<String, List<Byte>> snapshot(final Path root) throws Exception {
    final Map<String, List<Byte>> result = new TreeMap<>();
    try (final var entries = Files.walk(root)) {
      for (final Path path : entries.toList()) {
        final List<Byte> bytes = new ArrayList<>();
        if (Files.isRegularFile(path)) {
          for (final byte value : Files.readAllBytes(path))
            bytes.add(value);
        }
        result.put(root.relativize(path).toString(), bytes);
      }
    }
    return result;
  }

  @Test
  @Timeout(120)
  void registeredFunctionsLeaveServerBoundariesUntouched() throws Exception {
    initializeLibrary();
    final AtomicInteger connections = new AtomicInteger();
    final HttpServer listener = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    listener.createContext("/", exchange -> {
      connections.incrementAndGet();
      final byte[] response = ("<a>" + MARKER + "</a>").getBytes();
      exchange.sendResponseHeaders(200, response.length);
      try (final var output = exchange.getResponseBody()) {
        output.write(response);
      }
      exchange.close();
    });
    listener.start();
    try {
      final Path fixtures = Files.createDirectory(directory.resolve("fixtures"));
      final Path marker = fixtures.resolve("marker");
      final Path missing = fixtures.resolve("missing");
      final Path json = Files.writeString(fixtures.resolve("json"), "[\"" + MARKER + "\"]");
      final Path folder = Files.createDirectory(fixtures.resolve("folder"));
      Files.writeString(folder.resolve(MARKER), MARKER);
      final String content = "<a>" + MARKER + "</a>";
      final List<String> names = List.of(marker.toString(), marker.toUri().toString(), json.toString(),
          folder.toString(), missing.toString(), "http://127.0.0.1:" + listener.getAddress().getPort() + "/");
      final Set<String> detected = new HashSet<>();
      boolean read = false;
      boolean written = false;
      int count = 0;
      for (final String name : names) {
        final List<Call> queries = calls(name);
        assertTrue(queries.size() > 100, "registered function surface is populated");
        for (final Call call : queries) {
          final String query = call.query();
          SirixFiles.recursiveRemove(fixtures);
          Files.createDirectories(folder);
          Files.writeString(folder.resolve(MARKER), MARKER);
          Files.writeString(json, "[\"" + MARKER + "\"]");
          Files.writeString(marker, content);
          final Map<String, List<Byte>> before = snapshot(fixtures);
          final int seen = connections.get();
          final String output = ResourceAccessScope.where(new NoFiles()).call(() -> execute(query));
          assertFalse(output.contains(MARKER), "a protected call exposed fixture content: " + call.identity());
          assertEquals(before, snapshot(fixtures), "a protected call changed fixtures: " + call.identity());
          assertEquals(seen, connections.get(), "a protected call connected: " + call.identity());
          final int positiveConnections = connections.get();
          final String positive = execute(query);
          if (positive.contains(MARKER) || !before.equals(snapshot(fixtures))
              || connections.get() > positiveConnections)
            detected.add(call.identity());
          read |= positive.contains(MARKER);
          written |= !before.equals(snapshot(fixtures));
          count++;
        }
      }
      for (final String known : List.of(IOFun.IO_NSURI + "#read", IOFun.IO_NSURI + "#write",
          IOFun.IO_NSURI + "#writeline", IOFun.IO_NSURI + "#ls", Bits.BIT_NSURI + "#mkdir", Bits.BIT_NSURI + "#load",
          JSONFun.JSON_NSURI + "#load", XMLFun.XML_NSURI + "#serialize")) {
        assertTrue(detected.contains(known), "unbound sweep detects " + known);
      }
      assertTrue(count > 100);
      assertTrue(read, "unbound sweep detects file reads");
      assertTrue(written, "unbound sweep detects file changes");
      assertTrue(connections.get() > 0, "unbound sweep detects connections");
    } finally {
      listener.stop(0);
    }
  }
}
