package io.sirix.utils;

import io.sirix.settings.Constants;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.zip.Deflater;

public class CompressionTest {

  @Test
  public void testCompressAndDecompress() throws java.lang.Exception {
    Path path = Paths.get("src", "test", "resources", "json").resolve("test.json");
    String string = Files.readString(path, Constants.DEFAULT_ENCODING);
    byte[] actual = TypedValue.getBytes(string);

    byte[] compressed = Compression.compress(actual, Deflater.BEST_COMPRESSION);
    String compressedString = new String(compressed);
    int actualSize = (new String(actual)).length();
    int compressedSize = compressedString.length();
    assertTrue("Compressed string size should be less than actual string", compressedSize < actualSize);

    byte[] decompressed = Compression.decompress(compressed);
    String decompressedString = new String(decompressed);
    int decompressedSize = decompressedString.length();
    assertTrue("Decompressed string size should be greater than compressed string", decompressedSize > compressedSize);
    assertTrue("Compressed String size should be equal to actual string", decompressedSize == actualSize);
    assertTrue("Compressed String should be same as actual string", decompressedString.equals(string));
  }

  /** Level 0 stores without compressing, so the level that is asked for is the level used. */
  @Test
  public void theLevelAskedForIsUsed() {
    final byte[] text = "abcabcabc".repeat(100).getBytes(StandardCharsets.UTF_8);
    final byte[] stored = Compression.compress(text, 0);
    final byte[] compressed = Compression.compress(text, 9);
    assertTrue("level 0 is larger than the text", stored.length > text.length);
    assertTrue("level 9 is smaller than the text", compressed.length < text.length);
    assertArrayEquals(text, Compression.decompress(stored));
    assertArrayEquals(text, Compression.decompress(compressed));
  }
}
