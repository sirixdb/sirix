package cost;

import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassHierarchyResolver;
import java.lang.classfile.ClassTransform;
import java.lang.classfile.CodeBuilder;
import java.lang.classfile.CodeElement;
import java.lang.classfile.CodeTransform;
import java.lang.classfile.Instruction;
import java.lang.classfile.Opcode;
import java.lang.classfile.instruction.FieldInstruction;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.MonitorInstruction;
import java.lang.classfile.instruction.NewMultiArrayInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.lang.classfile.instruction.NewPrimitiveArrayInstruction;
import java.lang.classfile.instruction.NewReferenceArrayInstruction;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.lang.instrument.UnmodifiableClassException;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * A Java agent that counts what the methods of {@code io.sirix} execute, in every thread; with the option
 * {@code all}, those of the libraries and of the streams and fork/join tasks of the JDK
 * too.
 *
 * <p>
 * Every bytecode is counted right before it runs, so that the number does not depend on the compiler
 * or on the machine. A call into code that is not counted counts as one.
 */
public final class Counter {

  public static final String[] NAMES = {"bytecodes", "volatile accesses", "atomic calls", "monitor enters", "allocations",
      "channel forces", "channel writes", "channel reads", "bytes written", "page reads"};

  public static final AtomicLongArray COUNTS = new AtomicLongArray(NAMES.length);

  public static volatile boolean on;

  private static final String PRODUCT = "io/sirix/";

  /** Hands a page read on to the reader that does it, which counts. */
  private static final String FORWARDING = "io/sirix/io/AbstractForwardingReader";

  /** What the option {@code all} counts as well: the libraries, and the streams and fork/join tasks of the JDK. */
  private static final List<String> LIBRARIES =
      List.of(PRODUCT, "it/unimi/", "org/roaringbitmap/", "io/brackit/", "com/github/", "java/util/stream/",
          "java/util/concurrent/ForkJoin", "java/util/concurrent/CountedCompleter", "java/util/concurrent/CompletableFuture");

  private static final ClassDesc SELF = ClassDesc.of(Counter.class.getName());

  private static final MethodTypeDesc TAKES_INT =
      MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_int);

  /** Classes of the JDK that count already. */
  private static final Set<Class<?>> COUNTING = new HashSet<>();

  private static Instrumentation agent;

  private static List<String> counted;

  private static final Map<String, Set<String>> VOLATILE_FIELDS = new ConcurrentHashMap<>();

  private Counter() {}

  /** Called by the instrumented code. */
  public static void hit(final int kind) {
    if (on) {
      COUNTS.getAndIncrement(kind);
    }
  }

  /** Called by the instrumented code with the result of a write. */
  public static void wrote(final int bytes) {
    if (on) {
      COUNTS.getAndAdd(8, bytes);
    }
  }

  public static void premain(final String arguments, final Instrumentation instrumentation) {
    agent = instrumentation;
    counted = "all".equals(arguments) ? LIBRARIES : List.of(PRODUCT);
    instrumentation.addTransformer(new ClassFileTransformer() {
      @Override
      public byte[] transform(final ClassLoader owner, final String name, final Class<?> redefined,
          final ProtectionDomain domain, final byte[] bytes) {
        // The JDK classes come by countLoaded: this method needs some of them, so they cannot change while they load.
        if (!isCounted(name) || name.startsWith("java/") == (redefined == null)) {
          return null;
        }
        final ClassLoader loader = owner == null ? ClassLoader.getSystemClassLoader() : owner;
        try {
          final ClassFile file = ClassFile.of(ClassFile.ClassHierarchyResolverOption.of(
              ClassHierarchyResolver.ofResourceParsing(loader).orElse(ClassHierarchyResolver.defaultResolver())));
          return file.transformClass(file.parse(bytes), ClassTransform.transformingMethodBodies(_ -> true,
              CodeTransform.ofStateful(() -> (code, element) -> count(code, element, loader, name.equals(FORWARDING)))));
        } catch (final RuntimeException | Error failed) {
          System.err.println("not counted: " + name + ": " + failed);
          return null;
        }
      }
    }, true);
  }

  /** Lets the classes of the JDK count that are loaded by now. */
  public static void countLoaded() throws UnmodifiableClassException {
    final List<Class<?>> loaded = new ArrayList<>();
    for (final Class<?> type : agent.getAllLoadedClasses()) {
      final String name = type.getName().replace('.', '/');
      if (name.startsWith("java/") && isCounted(name) && agent.isModifiableClass(type) && COUNTING.add(type)) {
        loaded.add(type);
      }
    }
    if (!loaded.isEmpty()) {
      agent.retransformClasses(loaded.toArray(Class<?>[]::new));
    }
  }

  private static boolean isCounted(final String name) {
    if (name == null) {
      return false;
    }
    for (final String prefix : counted) {
      if (name.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static void count(final CodeBuilder code, final CodeElement element, final ClassLoader loader,
      final boolean forwards) {
    if (element instanceof final Instruction instruction) {
      code.loadConstant(0).invokestatic(SELF, "hit", TAKES_INT);
      final int kind = kindOf(instruction, loader);
      if (kind > 0 && !(kind == 9 && forwards)) {
        code.loadConstant(kind).invokestatic(SELF, "hit", TAKES_INT);
      }
    }
    code.with(element);
    if (element instanceof final InvokeInstruction call && call.typeSymbol().returnType().equals(ConstantDescs.CD_int)
        && kindOf(call.owner().asInternalName(), call.name().stringValue()) == 6) {
      code.dup().invokestatic(SELF, "wrote", TAKES_INT);
    }
  }

  private static int kindOf(final Instruction instruction, final ClassLoader loader) {
    return switch (instruction) {
      case final FieldInstruction access when volatileFields(loader, access.owner().asInternalName()).contains(
          access.name().stringValue()) -> 1;
      case final InvokeInstruction call -> kindOf(call.owner().asInternalName(), call.name().stringValue());
      case final MonitorInstruction monitor when monitor.opcode() == Opcode.MONITORENTER -> 3;
      case final NewObjectInstruction _ -> 4;
      case final NewPrimitiveArrayInstruction _ -> 4;
      case final NewReferenceArrayInstruction _ -> 4;
      case final NewMultiArrayInstruction _ -> 4;
      default -> 0;
    };
  }

  private static int kindOf(final String owner, final String method) {
    if (owner.startsWith("java/util/concurrent/atomic/") || owner.equals("java/lang/invoke/VarHandle")
        || (owner.equals("jdk/internal/misc/Unsafe") && method.matches("(compareAnd|getAnd).*"))) {
      return 2;
    }
    if (owner.equals("io/sirix/io/Reader") && method.startsWith("read") && !method.startsWith("readUberPage")) {
      return 9;
    }
    if (!owner.equals("java/nio/channels/FileChannel")) {
      return 0;
    }
    return switch (method) {
      case "force" -> 5;
      case "write" -> 6;
      case "read" -> 7;
      default -> 0;
    };
  }

  private static Set<String> volatileFields(final ClassLoader loader, final String owner) {
    if (!owner.startsWith(PRODUCT) && !owner.startsWith("java/util/")) {
      return Set.of();
    }
    return VOLATILE_FIELDS.computeIfAbsent(owner, name -> {
      final Set<String> fields = new HashSet<>();
      try (final InputStream in = loader.getResourceAsStream(name + ".class")) {
        ClassFile.of().parse(in.readAllBytes()).fields().forEach(field -> {
          if ((field.flags().flagsMask() & ClassFile.ACC_VOLATILE) != 0) {
            fields.add(field.fieldName().stringValue());
          }
        });
      } catch (final Exception unreadable) {
        throw new IllegalStateException(name, unreadable);
      }
      return fields;
    });
  }
}
