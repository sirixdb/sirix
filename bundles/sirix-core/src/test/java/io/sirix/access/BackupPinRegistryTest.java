package io.sirix.access;

import io.sirix.spec.Verifies;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-614: who may drop what while backups hold pins, without any database behind it. */
@Verifies("TXN-614")
final class BackupPinRegistryTest {

  private static final Path DATABASE = Path.of("db");

  private final BackupPinRegistry registry = new BackupPinRegistry();

  @Test
  @DisplayName("TXN-614: a name stays pinned until every backup that pinned it has released it")
  void releasingOnePinKeepsTheOthers() {
    registry.pin("shared");
    registry.pin("shared");
    registry.pin("own");
    registry.unpin(Set.of("shared", "own"));
    assertTrue(registry.isPinned("shared"));
    assertFalse(registry.isPinned("own"));
    assertThrows(IllegalStateException.class, () -> registry.requireNotPinned("shared"));
    registry.unpin(Set.of("shared"));
    assertDoesNotThrow(() -> registry.requireNotPinned("shared"));
  }

  @Test
  @DisplayName("TXN-614: no backup can pin once the removal of its database was admitted")
  void anAdmittedRemovalExcludesNewPins() {
    registry.beginDatabaseRemoval(DATABASE);
    assertThrows(IllegalStateException.class, () -> registry.pin("one"));
    assertFalse(registry.isPinned("one"));
    registry.endDatabaseRemoval(); // the removal failed and left the database open
    registry.pin("one");
    assertTrue(registry.isPinned("one"));
  }

  @Test
  @DisplayName("TXN-614: a refused removal does not stop later backups")
  void aRefusedRemovalLeavesTheRegistryUsable() {
    registry.pin("one");
    final IllegalStateException refusal =
        assertThrows(IllegalStateException.class, () -> registry.beginDatabaseRemoval(DATABASE));
    assertTrue(refusal.getMessage().contains("backup in progress"));
    registry.pin("two");
    registry.unpin(Set.of("one", "two"));
    assertDoesNotThrow(() -> registry.beginDatabaseRemoval(DATABASE));
  }
}
