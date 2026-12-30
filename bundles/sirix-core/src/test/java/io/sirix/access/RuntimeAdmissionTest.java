package io.sirix.access;

import io.sirix.exception.SirixUsageException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mockStatic;

/** JAPI-115: runtime refusal precedes storage admission, for both document types. */
@Verifies("JAPI-115")
final class RuntimeAdmissionTest {
  @TempDir
  Path directory;

  @Test
  void refusedRuntimeLeavesEveryStorageEntryPointUntouched() {
    final Path path = directory.resolve("database");
    final var refusal = new SirixUsageException("SirixDB needs the JVM option --add-modules=jdk.incubator.vector");
    final var user = new User("reader", UUID.randomUUID());
    Databases.getGlobalBufferManager();
    // The environment verdict is the boundary; actual public storage calls and effects are tested.
    try (final var runtime = mockStatic(RuntimeRequirements.class)) {
      runtime.when(RuntimeRequirements::check).thenThrow(refusal);
      for (int attempt = 0; attempt < 2; attempt++) {
        assertSame(refusal, assertThrows(SirixUsageException.class,
            () -> Databases.createJsonDatabase(new DatabaseConfiguration(path))));
        assertSame(refusal, assertThrows(SirixUsageException.class,
            () -> Databases.createXmlDatabase(new DatabaseConfiguration(path))));
        assertSame(refusal, assertThrows(SirixUsageException.class,
            () -> Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(path))));
        assertSame(refusal, assertThrows(SirixUsageException.class,
            () -> Databases.createAndOpenXmlDatabase(new DatabaseConfiguration(path))));
        assertSame(refusal, assertThrows(SirixUsageException.class, () -> Databases.openJsonDatabase(path)));
        assertSame(refusal, assertThrows(SirixUsageException.class, () -> Databases.openXmlDatabase(path)));
        assertSame(refusal, assertThrows(SirixUsageException.class, () -> Databases.openJsonDatabase(path, user)));
        assertSame(refusal, assertThrows(SirixUsageException.class, () -> Databases.openXmlDatabase(path, user)));
        assertSame(refusal, assertThrows(SirixUsageException.class, Databases::getGlobalBufferManager));
        assertFalse(Files.exists(path), "runtime refusal must precede all filesystem effects");
      }
    }
  }
}
