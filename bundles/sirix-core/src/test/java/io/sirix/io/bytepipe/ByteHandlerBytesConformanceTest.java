package io.sirix.io.bytepipe;

import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.TinkJsonProtoKeysetFormat;
import com.google.crypto.tink.streamingaead.PredefinedStreamingAeadParameters;
import com.google.crypto.tink.streamingaead.StreamingAeadConfig;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the byte handlers store, undone from the public texts that FMT-266 and FMT-267 name, with the
 * ciphers of the platform and without the library that wrote it.
 */
class ByteHandlerBytesConformanceTest {

  private static final int HEAD = 40;
  private static final int SEGMENT = 4096;
  private static final int TAG = 32;

  @TempDir
  Path resource;

  @BeforeEach
  void storeKey() throws GeneralSecurityException, IOException {
    StreamingAeadConfig.register();
    final KeysetHandle handle = KeysetHandle.generateNew(PredefinedStreamingAeadParameters.AES256_CTR_HMAC_SHA256_4KB);
    final Path directory = Files.createDirectory(resource.resolve("encryption"));
    Files.writeString(directory.resolve("encryptionKey.json"),
        TinkJsonProtoKeysetFormat.serializeKeyset(handle, InsecureSecretKeyAccess.get()));
  }

  @Test
  @Verifies("FMT-266")
  @DisplayName("the first name of a list is the outermost on disk")
  void firstNameIsOutermost() throws Exception {
    final byte[] page = page(3000);
    assertArrayEquals(page, inflate(decrypt(stored(page, new Encryptor(resource), new DeflateCompressor()))));
    assertArrayEquals(page, decrypt(inflate(stored(page, new DeflateCompressor(), new Encryptor(resource)))));
  }

  @Test
  @Verifies("FMT-266")
  @DisplayName("deflate is a zlib stream with a window of 32 KiB, the default level and no dictionary")
  void deflate() throws Exception {
    final byte[] page = page(3000);
    final byte[] stored = stored(page, new DeflateCompressor());
    assertEquals(0x789c, ByteBuffer.wrap(stored).getShort());
    assertArrayEquals(page, inflate(stored));
  }

  @Test
  @Verifies("FMT-266")
  @DisplayName("an LZ4 frame names minus the length of a page that is stored as it is")
  void shortPageInAnLz4Frame() {
    final byte[] page = page(63);
    final byte[] frame = new FFILz4Compressor().compress(MemorySegment.ofArray(page)).toArray(ValueLayout.JAVA_BYTE);
    assertEquals(-63, ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN).getInt());
    assertArrayEquals(page, Arrays.copyOfRange(frame, 4, frame.length));
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"deflate", "encryptor"})
  @Verifies("FMT-266")
  @DisplayName("a resource with LZ4 beside a stream is refused and leaves nothing behind")
  void lz4BesideAStream(final String other) throws IOException {
    final Path path = resource.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      final Path directory = path.resolve("resources").resolve("mixed");
      final ByteHandler stream = other.equals("deflate")
          ? new DeflateCompressor()
          : new Encryptor(directory);
      for (final ByteHandlerPipeline mixed : new ByteHandlerPipeline[] {
          new ByteHandlerPipeline(new FFILz4Compressor(), stream),
          new ByteHandlerPipeline(stream, new FFILz4Compressor())}) {
        assertThrows(UnsupportedOperationException.class, () -> database.createResource(
            ResourceConfiguration.newBuilder("mixed").byteHandlerPipeline(mixed).build()));
        assertFalse(database.existsResource("mixed"));
        assertFalse(Files.exists(directory));
      }
    }
  }

  @ParameterizedTest(name = "{0} bytes")
  @ValueSource(ints = {0, 1, 4024, 4025, 8088, 8089})
  @Verifies("FMT-267")
  @DisplayName("an encrypted page is the public stream, segment by segment")
  void encryptedPage(final int size) throws Exception {
    final byte[] page = page(size);
    final byte[] stored = stored(page, new Encryptor(resource));
    final int segments = 1 + Math.max(0, (size - 4024 + 4063) / 4064);
    assertEquals(HEAD + size + segments * TAG, stored.length);
    assertArrayEquals(page, decrypt(stored));
    assertFalse(Arrays.equals(stored, stored(page, new Encryptor(resource))), "every page has its own salt");
    for (final int at : new int[] {0, 1, 33, HEAD, stored.length - 1}) {
      final byte[] changed = stored.clone();
      changed[at] ^= 1;
      assertThrows(Exception.class, () -> read(changed), "byte " + at);
    }
    if (segments > 1) {
      final byte[] shortened = Arrays.copyOf(stored, SEGMENT * (segments - 1));
      assertThrows(Exception.class, () -> read(shortened), "without the last segment");
    }
  }

  private byte[] read(final byte[] stored) throws IOException {
    return new Encryptor(resource).deserialize(new ByteArrayInputStream(stored)).readAllBytes();
  }

  private static byte[] stored(final byte[] page, final ByteHandler... handlers) throws IOException {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (OutputStream out = new ByteHandlerPipeline(handlers).serialize(bytes)) {
      out.write(page);
    }
    return bytes.toByteArray();
  }

  private static byte[] page(final int size) {
    final byte[] page = new byte[size];
    for (int i = 0; i < size; i++) {
      page[i] = (byte) (i % 97);
    }
    return page;
  }

  private static byte[] inflate(final byte[] stored) throws DataFormatException {
    final Inflater inflater = new Inflater();
    try {
      inflater.setInput(stored);
      final byte[] out = new byte[1 << 16];
      final int length = inflater.inflate(out);
      assertTrue(inflater.finished() && inflater.getRemaining() == 0, "one stream and nothing behind it");
      return Arrays.copyOf(out, length);
    } finally {
      inflater.end();
    }
  }

  private byte[] decrypt(final byte[] stored) throws GeneralSecurityException, IOException {
    assertEquals(HEAD, stored[0]);
    final byte[] extracted = hmac(Arrays.copyOfRange(stored, 1, 33), inputKey());
    final byte[] aes = hmac(extracted, new byte[] {1});
    final byte[] mac = hmac(extracted, ByteBuffer.allocate(33).put(aes).put((byte) 2).array());
    final ByteArrayOutputStream page = new ByteArrayOutputStream();
    int at = HEAD;
    int end = Math.min(SEGMENT, stored.length);
    for (int number = 0;; number++) {
      final byte[] nonce = ByteBuffer.allocate(16)
                                     .put(stored, 33, 7)
                                     .putInt(number)
                                     .put((byte) (end == stored.length
                                         ? 1
                                         : 0))
                                     .array();
      final byte[] body = Arrays.copyOfRange(stored, at, end - TAG);
      final byte[] tag = hmac(mac, ByteBuffer.allocate(16 + body.length).put(nonce).put(body).array());
      assertTrue(MessageDigest.isEqual(tag, Arrays.copyOfRange(stored, end - TAG, end)), "tag of segment " + number);
      final Cipher cipher = Cipher.getInstance("AES/CTR/NoPadding");
      cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(aes, "AES"), new IvParameterSpec(nonce));
      page.write(cipher.doFinal(body));
      if (end == stored.length) {
        return page.toByteArray();
      }
      at = end;
      end = Math.min(end + SEGMENT, stored.length);
    }
  }

  /** The field 3 at the end of the message; in front of it stand the parameters of FMT-267, byte by byte. */
  private byte[] inputKey() throws IOException {
    final Matcher value = Pattern.compile("\"value\"\\s*:\\s*\"([^\"]+)\"")
                                 .matcher(Files.readString(resource.resolve("encryption").resolve("encryptionKey.json")));
    assertTrue(value.find());
    final byte[] message = Base64.getDecoder().decode(value.group(1));
    assertArrayEquals(new byte[] {0x12, 13, 0x08, (byte) 0x80, 0x20, 0x10, 32, 0x18, 3, 0x22, 4, 0x08, 3, 0x10, 32, 0x1a,
        32}, Arrays.copyOf(message, 17));
    assertEquals(17 + 32, message.length);
    return Arrays.copyOfRange(message, 17, 49);
  }

  private static byte[] hmac(final byte[] key, final byte[] bytes) throws GeneralSecurityException {
    final Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    return mac.doFinal(bytes);
  }
}
