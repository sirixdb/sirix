import java.io.File;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * Loads every class of a published jar and resolves its signatures against the class path the jar
 * was resolved with (spec: OPS-104): a dependency the metadata forgets is reported by name.
 */
public final class LinkCheck {
  public static void main(final String[] args) throws Exception {
    int classes = 0;
    int failures = 0;
    final ClassLoader loader = LinkCheck.class.getClassLoader();
    try (final var jar = new JarFile(new File(args[0]))) {
      for (final JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        final String name = entry.getName();
        if (!name.startsWith("io/sirix/") || !name.endsWith(".class") || name.endsWith("package-info.class")) {
          continue;
        }
        classes++;
        try {
          final Class<?> type =
              Class.forName(name.substring(0, name.length() - ".class".length()).replace('/', '.'), false, loader);
          type.getDeclaredMethods();
          type.getDeclaredConstructors();
          type.getDeclaredFields();
        } catch (final LinkageError | ClassNotFoundException error) {
          failures++;
          System.err.println(name + ": " + error);
        }
      }
    }
    if (classes == 0) {
      System.err.println("The jar holds no io.sirix class");
      failures++;
    }
    System.out.println(failures == 0
        ? "every class loads"
        : failures + " of " + classes + " classes do not load");
    System.exit(failures == 0
        ? 0
        : 1);
  }
}
