package io.sirix.access;

import io.sirix.exception.SirixUsageException;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;

/**
 * Names a missing JVM option at the first call into the library (JAPI-115).
 *
 * <p>
 * Without this check a program without the vector module gets as far as creating a database and
 * then fails with {@link NoClassDefFoundError} inside a page class. The state of the options cannot
 * change while a JVM runs, so it is found out once, when this class is initialised;
 * {@link #check()} reads one constant and allocates nothing when nothing is missing.
 */
public final class RuntimeRequirements {

  private static final String VECTOR_MODULE = "jdk.incubator.vector";

  private static final String GUIDE = "https://github.com/sirixdb/sirix/blob/main/docs/operations.md#2-jvm-options";

  /** What is missing, or {@code null}. A message, so that initialising this class never fails. */
  private static final @Nullable String PROBLEM = problemOfThisJvm();

  private RuntimeRequirements() {
    throw new AssertionError("no instances");
  }

  /**
   * Refuses to continue in a JVM that lacks an option SirixDB needs.
   *
   * @throws SirixUsageException if an option is missing; the message names it and says where to add
   *         it
   */
  public static void check() {
    if (PROBLEM != null) {
      throw new SirixUsageException(PROBLEM);
    }
  }

  private static @Nullable String problemOfThisJvm() {
    // The options of a native image are fixed when it is built.
    if (System.getProperty("org.graalvm.nativeimage.imagecode") != null) {
      return null;
    }
    final Module library = RuntimeRequirements.class.getModule();
    return missing(RuntimeRequirements.class.getClassLoader(), RuntimeRequirements::useNativeAccess, library.isNamed()
        ? library.getName()
        : "ALL-UNNAMED");
  }

  /**
   * Describes the first missing option.
   *
   * @param loader the loader through which the library finds the vector module
   * @param nativeAccess makes one restricted call; throws {@link IllegalCallerException} if denied
   * @param library the name by which {@code --enable-native-access} knows the library's module
   * @return the message for the user, or {@code null} if nothing is missing
   */
  static @Nullable String missing(final ClassLoader loader, final Runnable nativeAccess, final String library) {
    try {
      Class.forName(VECTOR_MODULE + ".Vector", false, loader);
    } catch (final ClassNotFoundException absent) {
      return describe("--add-modules=" + VECTOR_MODULE, "this JVM was started without it");
    }
    try {
      nativeAccess.run();
    } catch (final IllegalCallerException denied) {
      return describe("--enable-native-access=" + library, "this JVM denies native access");
    }
    return null;
  }

  /**
   * A restricted method that does nothing. In a JVM that only warns about native access, the warning
   * that the storage engine would cause a moment later appears here.
   */
  private static void useNativeAccess() {
    MemorySegment.NULL.reinterpret(0);
  }

  private static String describe(final String option, final String reason) {
    return "SirixDB needs the JVM option " + option + ", and " + reason + ". Add it where your program starts:\n"
        + "  java:       java " + option + " -cp ... YourProgram\n" //
        + "  Gradle:     application { applicationDefaultJvmArgs = [\"" + option + "\"] }\n"
        + "  Maven:      <argument>" + option + "</argument> for exec-maven-plugin, goal exec:exec\n"
        + "  mvn exec:java runs inside Maven: export MAVEN_OPTS=\"" + option + "\"\n" //
        + "More: " + GUIDE;
  }
}
