package io.sirix.io;

import io.sirix.exception.SirixIOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;

final class SuperblockValidatorTest {
  @Test
  void absoluteAndAliasedPathsShareValidationAndInvalidation(@TempDir final Path dir) throws IOException {
    final Path file = dir.resolve("sirix.data").toAbsolutePath().normalize();
    final Path alias = dir.resolve(".").resolve("sirix.data");
    try {
      Files.createFile(file);
      SuperblockValidator.validateOnce(file, Superblock.ROLE_DATA, 1, 2);
      Files.write(file, new byte[] {0});
      assertThrows(SirixIOException.class, () -> SuperblockValidator.validateOnce(file, Superblock.ROLE_DATA, 1, 2));
      final var header = Superblock.build(Superblock.ROLE_DATA, 1, 2);
      final byte[] bytes = new byte[header.remaining()];
      header.get(bytes);
      Files.write(file, bytes);
      SuperblockValidator.validateOnce(alias, Superblock.ROLE_DATA, 1, 2);
      // Simulate out-of-band damage. A validated path remains memoized only until the resource sweep.
      Files.write(file, new byte[] {0});
      SuperblockValidator.validateOnce(file, Superblock.ROLE_DATA, 1, 2);
      SuperblockValidator.validateOnce(alias, Superblock.ROLE_DATA, 1, 2);
      SuperblockValidator.invalidateUnder(dir.resolve("."));
      assertThrows(SirixIOException.class, () -> SuperblockValidator.validateOnce(file, Superblock.ROLE_DATA, 1, 2));
      assertThrows(SirixIOException.class, () -> SuperblockValidator.validateOnce(alias, Superblock.ROLE_DATA, 1, 2));
    } finally {
      SuperblockValidator.invalidateUnder(dir);
    }
  }
}
