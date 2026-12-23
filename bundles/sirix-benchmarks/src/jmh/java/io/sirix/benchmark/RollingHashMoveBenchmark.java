package io.sirix.benchmark;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Cost of a move and of a rename inside one write transaction, with and without node hashes
 * (TXN-909, TXN-910). Each invocation changes the document and changes it back, so every invocation
 * meets the same document; nothing is committed, so the figure is the in-memory maintenance of
 * links, counts and hashes and no page write.
 *
 * <p>
 * The edited records sit below a chain of {@link #DEPTH} containers: a move rewrites the hashes of
 * that many ancestors. The benchmark uses only API that exists before and after the own-hash
 * change, so one source file serves both arms of a timed comparison (CONV-302).
 *
 * <pre>
 * ./gradlew :sirix-benchmarks:jmh -Pjmh.includes='.*RollingHashMoveBenchmark.*'
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 10, time = 1)
@Measurement(iterations = 20, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "--enable-preview", "-Xms2g",
        "-Xmx2g"})
public class RollingHashMoveBenchmark {

  /** Containers between the document root and the two parents the benchmarks edit. */
  static final int DEPTH = 8;

  /** Children of each of the two parents. */
  static final int CHILDREN = 64;

  private static final String RESOURCE = "doc";

  // ===== XML ==============================================================================

  /** A comment moved from the middle of its parent to another middle position and back. */
  @Benchmark
  public void xmlMoveLeafAmongSiblings(final XmlDocument state) {
    final XmlNodeTrx writer = state.writer;
    writer.moveTo(state.leafTarget);
    writer.moveSubtreeToRightSibling(state.leaf);
    writer.moveTo(state.leafHome);
    writer.moveSubtreeToRightSibling(state.leaf);
  }

  /** An element with a text child moved to the first position of another parent and back. */
  @Benchmark
  public void xmlMoveElementToAnotherParent(final XmlDocument state) {
    final XmlNodeTrx writer = state.writer;
    writer.moveTo(state.otherParent);
    writer.moveSubtreeToFirstChild(state.element);
    writer.moveTo(state.elementHome);
    writer.moveSubtreeToRightSibling(state.element);
  }

  /** An element with a text child renamed and renamed back. */
  @Benchmark
  public void xmlRenameElement(final XmlDocument state) {
    final XmlNodeTrx writer = state.writer;
    writer.moveTo(state.element);
    writer.setName(state.otherName);
    writer.setName(state.name);
  }

  // ===== JSON =============================================================================

  /** A number moved from the middle of its array to another middle position and back. */
  @Benchmark
  public void jsonMoveScalarAmongSiblings(final JsonDocument state) {
    final JsonNodeTrx writer = state.writer;
    writer.moveTo(state.leafTarget);
    writer.moveSubtreeToRightSibling(state.leaf);
    writer.moveTo(state.leafHome);
    writer.moveSubtreeToRightSibling(state.leaf);
  }

  /** An object with one member moved to the first position of another array and back. */
  @Benchmark
  public void jsonMoveObjectToAnotherParent(final JsonDocument state) {
    final JsonNodeTrx writer = state.writer;
    writer.moveTo(state.otherParent);
    writer.moveSubtreeToFirstChild(state.object);
    writer.moveTo(state.objectHome);
    writer.moveSubtreeToRightSibling(state.object);
  }

  // ===== fixtures =========================================================================

  /** The resource choice both documents share. */
  @State(Scope.Thread)
  public abstract static class Document {

    @Param({"ROLLING", "NONE"})
    public HashType hashKind;

    Path directory;

    ResourceConfiguration resourceConfiguration() {
      return ResourceConfiguration.newBuilder(RESOURCE).hashType(hashKind).build();
    }

    void deleteDirectory() throws IOException {
      try (Stream<Path> paths = Files.walk(directory)) {
        paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
      }
    }
  }

  /**
   * Two parents of {@link #CHILDREN} children each, elements with a text child alternating with
   * comments. The parents {@code p} and {@code q} sit below nested {@code d} elements inside
   * {@code r}; each repeats {@code <e>t</e><!--c-->}.
   */
  public static class XmlDocument extends Document {

    final QNm name = new QNm("e");
    final QNm otherName = new QNm("renamed");

    Database<XmlResourceSession> database;
    XmlResourceSession session;
    XmlNodeTrx writer;

    long leaf;
    long leafHome;
    long leafTarget;
    long element;
    long elementHome;
    long otherParent;

    @Setup(Level.Trial)
    public void open() throws IOException {
      directory = Files.createTempDirectory("sirix-rolling-hash-move-xml");
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      database = Databases.openXmlDatabase(directory);
      database.createResource(resourceConfiguration());
      session = database.beginResourceSession(RESOURCE);
      writer = session.beginNodeTrx();
      final StringBuilder document = new StringBuilder(8 * 1024).append("<r>");
      for (int i = 0; i < DEPTH - 1; i++) {
        document.append("<d>");
      }
      for (final String parent : new String[] {"p", "q"}) {
        document.append('<').append(parent).append('>');
        for (int i = 0; i < CHILDREN / 2; i++) {
          document.append("<e>t").append(i).append("</e><!--c").append(i).append("-->");
        }
        document.append("</").append(parent).append('>');
      }
      for (int i = 0; i < DEPTH - 1; i++) {
        document.append("</d>");
      }
      document.append("</r>");
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.toString()), XmlNodeTrx.Commit.No);
      writer.commit();

      writer.moveToDocumentRoot();
      // <r> and the chain of <d> elements.
      for (int i = 0; i < DEPTH; i++) {
        writer.moveToFirstChild();
      }
      // <p>; its children are e, comment, e, comment, ...
      writer.moveToFirstChild();
      final long parent = writer.getNodeKey();
      writer.moveToRightSibling();
      otherParent = writer.getNodeKey();
      final long[] children = new long[CHILDREN];
      writer.moveTo(parent);
      writer.moveToFirstChild();
      for (int i = 0; i < CHILDREN; i++) {
        children[i] = writer.getNodeKey();
        if (!writer.moveToRightSibling() && i < CHILDREN - 1) {
          throw new IllegalStateException("fixture has fewer than " + CHILDREN + " children");
        }
      }
      leaf = children[21];
      leafHome = children[20];
      leafTarget = children[40];
      element = children[10];
      elementHome = children[9];
    }

    @TearDown(Level.Trial)
    public void close() throws IOException {
      writer.rollback();
      writer.close();
      session.close();
      database.close();
      deleteDirectory();
    }
  }

  /**
   * {@code {"d":{"d":...{"p":[1,{"k":1},2,{"k":2},...],"q":[...]}}}}: two arrays of {@link #CHILDREN}
   * items each, numbers alternating with one-member objects.
   */
  public static class JsonDocument extends Document {

    Database<JsonResourceSession> database;
    JsonResourceSession session;
    JsonNodeTrx writer;

    long leaf;
    long leafHome;
    long leafTarget;
    long object;
    long objectHome;
    long otherParent;

    @Setup(Level.Trial)
    public void open() throws IOException {
      directory = Files.createTempDirectory("sirix-rolling-hash-move-json");
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      database = Databases.openJsonDatabase(directory);
      database.createResource(resourceConfiguration());
      session = database.beginResourceSession(RESOURCE);
      writer = session.beginNodeTrx();
      final StringBuilder document = new StringBuilder(8 * 1024);
      for (int i = 0; i < DEPTH - 1; i++) {
        document.append("{\"d\":");
      }
      document.append('{');
      for (final String parent : new String[] {"p", "q"}) {
        document.append('"').append(parent).append("\":[");
        for (int i = 0; i < CHILDREN / 2; i++) {
          document.append(i == 0
              ? ""
              : ",").append(i).append(",{\"k\":").append(i).append('}');
        }
        document.append(']')
                .append("p".equals(parent)
                    ? ","
                    : "");
      }
      document.append('}');
      for (int i = 0; i < DEPTH - 1; i++) {
        document.append('}');
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.toString()), JsonNodeTrx.Commit.NO);
      writer.commit();

      writer.moveToDocumentRoot();
      // The root object, then one member per level of the chain.
      for (int i = 0; i < DEPTH; i++) {
        writer.moveToFirstChild();
      }
      // On the innermost object; its members are "p" and "q".
      writer.moveToFirstChild();
      final long parent = writer.getNodeKey();
      writer.moveToRightSibling();
      otherParent = writer.getNodeKey();
      final long[] children = new long[CHILDREN];
      writer.moveTo(parent);
      writer.moveToFirstChild();
      for (int i = 0; i < CHILDREN; i++) {
        children[i] = writer.getNodeKey();
        if (!writer.moveToRightSibling() && i < CHILDREN - 1) {
          throw new IllegalStateException("fixture has fewer than " + CHILDREN + " children");
        }
      }
      leaf = children[20];
      leafHome = children[19];
      leafTarget = children[40];
      object = children[11];
      objectHome = children[10];
    }

    @TearDown(Level.Trial)
    public void close() throws IOException {
      writer.rollback();
      writer.close();
      session.close();
      database.close();
      deleteDirectory();
    }
  }
}
