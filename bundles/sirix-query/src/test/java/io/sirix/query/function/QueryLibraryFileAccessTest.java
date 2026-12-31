package io.sirix.query.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.jdm.Function;
import io.brackit.query.module.Functions;
import io.sirix.query.SirixCompileChain;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.constantpool.MemberRefEntry;
import java.lang.classfile.constantpool.PoolEntry;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * REST-226: a query sent to the server opens no file or URL there, through a function nobody has
 * listed either.
 *
 * <p>
 * {@link ServerFileAccess} names the functions of the query library that open files, and a list by
 * itself proves only the list. This test reads the class files of the library this build resolves
 * and finds every class that can open a file, a connection or a process, directly or through one of
 * the library's own {@link #OPENERS}. A release of the library that adds one fails here, until
 * somebody has decided what asks the policy before a query reaches it.
 * </p>
 */
@Verifies("REST-226")
final class QueryLibraryFileAccessTest {

  private static final String LIBRARY = "io/brackit/query/";

  private static final String CLASS_FILE = ".class";

  private static final String SIRIX_FUNCTIONS = "io/sirix/query/function/";

  /** Packages of the platform that reach files, connections or parsers that resolve an address. */
  private static final List<String> OPENING_PACKAGES = List.of("java/nio/file/", "java/nio/channels/", "java/net/",
      "java/util/zip/", "java/util/jar/", "java/sql/", "java/rmi/", "javax/naming/", "javax/script/",
      "javax/xml/parsers/", "javax/xml/stream/XMLInputFactory", "javax/xml/transform/", "javax/xml/validation/",
      "javax/xml/xpath/", "org/xml/sax/XMLReader", "org/xml/sax/InputSource");

  /** Classes and single methods of the platform that do the same. */
  private static final Set<String> OPENING_MEMBERS = Set.of("java/io/File", "java/io/FileInputStream",
      "java/io/FileOutputStream", "java/io/FileReader", "java/io/FileWriter", "java/io/RandomAccessFile",
      "java/util/Scanner", "java/util/ServiceLoader", "java/lang/ProcessBuilder", "java/lang/Runtime.exec",
      "java/lang/Runtime.load", "java/lang/Runtime.loadLibrary", "java/lang/System.load",
      "java/lang/System.loadLibrary", "java/lang/System.getenv", "java/lang/ClassLoader");

  /** Types of those packages that only name something. */
  private static final Set<String> NAMES =
      Set.of("java/net/URI", "java/net/URISyntaxException", "java/net/URLEncoder", "java/net/URLDecoder");

  /**
   * The library's own classes that open what their caller names; whoever uses one can open it too.
   */
  private static final Set<String> OPENERS =
      Set.of("BrackitQueryContext", "compiler/BaseResolver", "compiler/CompileChain", "function/json/MappedJsonScanner",
          "jsonitem/ParserStream", "jsonitem/SimpleJsonStore", "node/SimpleNodeStore", "node/parser/DocumentParser",
          "node/parser/ParserStream", "node/parser/RelativeEntityResolver", "operator/vectorized/ParallelGroupByExec",
          "util/io/URIHandler", "util/io/URLInputStream", "util/io/URLOutputStream", "util/dot/DotUtil");

  /**
   * Every class of the library that can open something, with the reason a query sent to the server
   * cannot use it to open what the query names.
   */
  private static final Set<String> REVIEWED = new TreeSet<>(List.of(
      // Functions: ServerFileAccess asks the policy before each of them.
      "function/bit/Load", "function/json/Load", "function/io/Ls", "function/io/Read", "function/io/Readline",
      "function/io/Write", "function/io/Writeline",
      // A document type declaration names files and URLs: ServerFileAccess asks before it is parsed.
      "function/bit/Parse", "node/parser/DocumentParser", "node/parser/RelativeEntityResolver",
      "node/parser/SAX2SubtreeHandlerAdapter",
      // bit:eval, its compile chain and its stores: EvalQuery takes their place.
      "BrackitQueryContext", "Query", "compiler/CompileChain", "function/bit/Eval", "jsonitem/SimpleJsonCollection",
      "jsonitem/SimpleJsonStore", "node/SimpleNodeStore",
      // Module imports: ServerFileModuleResolver asks before it opens a location.
      "compiler/BaseResolver",
      // What the functions above are built on.
      "jsonitem/ParserStream", "node/parser/ParserStream", "util/io/IOUtils", "util/io/URIHandler",
      "util/io/URLInputStream", "util/io/URLOutputStream",
      // Temporary files whose names and directory the operator chooses, never the query.
      "block/GroupBy", "operator/SpillableGroupBy", "util/sort/TupleSort",
      // The library's own command lines and the self-tests in their main methods.
      "BrackitJq", "Main", "compiler/optimizer/walker/topdown/GroupByAggregates",
      "compiler/optimizer/walker/topdown/ScopeWalker", "expr/ArrayExpr", "expr/ObjectExpr", "expr/ProjectionExpr",
      "function/json/MappedJsonScanner", "operator/GroupBy", "operator/vectorized/ParallelGroupByExec",
      "operator/vectorized/VectorizedGroupByExec",
      // Drawings of plans for a developer, and the configuration of the process.
      "compiler/AST", "compiler/optimizer/walker/Walker", "compiler/profiler/ProfilingCompiler", "util/Cfg",
      "util/dot/DotContext", "util/dot/DotUtil",
      // Subclasses of a compile chain that no function creates.
      "compiler/BlockCompileChain"));

  /** Sirix's own query functions that open something, reviewed in the same way. */
  private static final Set<String> REVIEWED_SIRIX_FUNCTIONS = new TreeSet<>(List.of(
      // Asks the policy before it opens the file.
      "xml/io/Serialize",
      // Under the server's content-only stores the argument is content and no source is opened
      // (REST-210).
      "jn/io/Load", "jn/io/ReplaceResourceFrom", "xml/io/Load", "xml/io/ReplaceResourceFrom",
      // Parses content without resolving an entity, and names a temporary directory itself.
      "xml/io/Import",
      // Reads the stored changes of the resource it compares.
      "jn/diff/Diff",
      // What the server's module resolver and bit:eval are built on.
      "EvalQuery", "ServerFileModuleResolver"));

  private static String outermost(final String internalName) {
    final int nested = internalName.indexOf('$');
    return nested < 0
        ? internalName
        : internalName.substring(0, nested);
  }

  private static boolean opens(final MemberRefEntry member) {
    final String owner = outermost(member.owner().asInternalName());
    final String name = member.name().stringValue();
    if (NAMES.contains(owner)) {
      return false;
    }
    if (owner.equals("java/nio/file/Path")) {
      return name.equals("toRealPath");
    }
    if (OPENING_MEMBERS.contains(owner) || OPENING_MEMBERS.contains(owner + "." + name)
        || OPENING_PACKAGES.stream().anyMatch(owner::startsWith)) {
      return true;
    }
    final String type = member.type().stringValue();
    if (owner.equals("java/io/PrintStream") || owner.equals("java/io/PrintWriter")
        || owner.equals("java/util/Formatter")) {
      return name.equals("<init>") && type.startsWith("(Ljava/lang/String;");
    }
    if (!owner.startsWith(LIBRARY)) {
      return false;
    }
    final String library = owner.substring(LIBRARY.length());
    return OPENERS.contains(library) || library.equals("Query") && name.equals("<init>")
        || library.equals("util/io/IOUtils") && type.contains("Ljava/io/File;");
  }

  private static void addIfOpening(final InputStream classFile, final String root, final Set<String> found)
      throws IOException {
    final ClassModel model = ClassFile.of().parse(classFile.readAllBytes());
    final String name = outermost(model.thisClass().asInternalName());
    for (final PoolEntry entry : model.constantPool()) {
      if (entry instanceof MemberRefEntry member && !outermost(member.owner().asInternalName()).equals(name)
          && opens(member)) {
        found.add(name.substring(root.length()));
        return;
      }
    }
  }

  private static Path codeSourceOf(final Class<?> type) throws URISyntaxException {
    return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
  }

  /** The names of the library's class files, below its package. */
  private static List<String> classesOfTheLibrary(final JarFile library) {
    return library.stream()
                  .map(JarEntry::getName)
                  .filter(name -> name.startsWith(LIBRARY) && name.endsWith(CLASS_FILE))
                  .toList();
  }

  private static JarFile library() throws IOException, URISyntaxException {
    return new JarFile(codeSourceOf(Query.class).toFile());
  }

  private static Set<String> openingClassesOfTheLibrary() throws IOException, URISyntaxException {
    final Set<String> found = new TreeSet<>();
    try (final JarFile library = library()) {
      for (final String name : classesOfTheLibrary(library)) {
        try (final InputStream classFile = library.getInputStream(library.getJarEntry(name))) {
          addIfOpening(classFile, LIBRARY, found);
        }
      }
    }
    return found;
  }

  @Test
  void everyClassOfTheLibraryThatOpensSomethingIsReviewed() throws IOException, URISyntaxException {
    assertEquals(REVIEWED, openingClassesOfTheLibrary());
  }

  /**
   * What the review is for: no such class of the library is left in the table a query is compiled
   * against. Every class of the library is initialized first, because a class may put its functions
   * into the table when it is first used, which can be long after the table was guarded.
   */
  @Test
  void noFunctionOfTheLibraryThatOpensSomethingIsLeftUnguarded() throws Exception {
    Class.forName(SirixCompileChain.class.getName());
    try (final JarFile library = library()) {
      for (final String name : classesOfTheLibrary(library)) {
        Class.forName(name.substring(0, name.length() - CLASS_FILE.length()).replace('/', '.'));
      }
    }
    final Set<String> opening = openingClassesOfTheLibrary();
    final Set<String> unguarded = new TreeSet<>();
    int functions = 0;
    for (final Function[] overloads : new Functions().getPredefinedFunctions().values()) {
      for (final Function function : overloads) {
        final String implementation = outermost(function.getClass().getName().replace('.', '/'));
        if (implementation.startsWith(LIBRARY)) {
          functions++;
          if (opening.contains(implementation.substring(LIBRARY.length()))) {
            unguarded.add(function.getName() + "/" + function.getSignature().getParams().length);
          }
        }
      }
    }
    assertTrue(functions > 100, "the table holds the library's functions: " + functions);
    assertEquals(Set.of(), unguarded);
  }

  @Test
  void everySirixFunctionThatOpensSomethingIsReviewed() throws IOException, URISyntaxException {
    final Set<String> found = new TreeSet<>();
    try (final Stream<Path> files = Files.walk(codeSourceOf(SirixCompileChain.class).resolve(SIRIX_FUNCTIONS))) {
      for (final Path file : files.filter(path -> path.toString().endsWith(CLASS_FILE)).toList()) {
        try (final InputStream classFile = Files.newInputStream(file)) {
          addIfOpening(classFile, SIRIX_FUNCTIONS, found);
        }
      }
    }
    assertEquals(REVIEWED_SIRIX_FUNCTIONS, found);
  }
}
