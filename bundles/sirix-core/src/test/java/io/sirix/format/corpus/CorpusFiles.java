package io.sirix.format.corpus;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import io.sirix.index.aggregate.DerivedIndexMaintainer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

/**
 * The files of a member: their digest without what FMT-406 allows to differ, and the archive they
 * are frozen in (FMT-408).
 */
final class CorpusFiles {

  static final String ARCHIVE_SUFFIX = ".zip";

  /** Names the archives of a release and their SHA-256, in the format of {@code sha256sum}. */
  static final String SUMS = "SHA256SUMS";

  private static final String LOCK = ".lock";
  private static final LocalDateTime ARCHIVE_TIME = LocalDateTime.of(1980, 1, 1, 0, 0);

  private CorpusFiles() {}

  // ------------------------------------------------------------------------------------- digest

  /**
   * One line a file of a member: its path and the digest of its content, or why the content may
   * differ. Two runs of the generator, on any two platforms, give the same lines.
   */
  static List<String> digest(final CorpusMember member, final Path directory) throws IOException {
    final List<String> lines = new ArrayList<>();
    for (final String name : files(directory)) {
      final Path file = directory.resolve(name);
      final String content;
      if (!member.reproducible() && (name.contains("/data/") || name.contains("/encryption/"))) {
        content = "varies " + member.variations().stream().sorted().toList();
      } else if (member.variations().contains(CorpusVariation.CLOCK) && name.equals(CorpusReader.ANSWERS)) {
        // The history of such a member names the time of each commit.
        content = sha256(String.join("\n",
            Files.readAllLines(file).stream().filter(line -> !line.startsWith("revision ")).toList()));
      } else if (name.endsWith(".obj") || name.contains("/update-operations/")) {
        final JsonObject document = withoutIdentity(json(file));
        if (name.contains(DerivedIndexMaintainer.SUFFIX)) {
          document.remove("resourceUuid"); // drawn by the engine when it creates the hidden resource
        }
        content = sha256(document.toString());
      } else if (name.contains("/indexes/")) {
        // The paths of a definition are a set and are written in no fixed order.
        content = sha256(String.join("\n", Files.readAllLines(file).stream().sorted().toList()));
      } else {
        content = sha256(Files.readAllBytes(file));
      }
      lines.add(member.name() + '/' + name + ' ' + content);
    }
    return lines;
  }

  /**
   * The settings and change files name the place of the store and the identity drawn at its creation.
   */
  private static JsonObject withoutIdentity(final JsonObject document) {
    document.remove("file");
    document.remove("incarnationId");
    document.remove("incarnation-id");
    place(document, "");
    return document;
  }

  // -------------------------------------------------------------------------------------- place

  /**
   * Writes the place of a member into its settings. A database only notes where it was created, but
   * an encrypted resource looks for its key there.
   *
   * @param directory the directory of the member
   * @param place the directory its settings have to name
   */
  static void relocate(final Path directory, final String place) throws IOException {
    final Path store = directory.resolve(CorpusHistory.STORE);
    final Path database = store.resolve("dbsetting.obj");
    final JsonObject settings = json(database);
    settings.addProperty("file", place + '/' + CorpusHistory.STORE);
    Files.writeString(database, settings.toString());
    final Path resource = store.resolve("resources").resolve(CorpusHistory.RESOURCE).resolve("ressetting.obj");
    final JsonObject configuration = json(resource);
    if (place(configuration, place + '/' + CorpusHistory.STORE + "/resources/" + CorpusHistory.RESOURCE)) {
      Files.writeString(resource, configuration.toString());
    }
  }

  private static boolean place(final JsonObject configuration, final String resource) {
    boolean placed = false;
    if (configuration.has("byteHandlerClasses")) {
      for (final JsonElement handler : configuration.getAsJsonArray("byteHandlerClasses")) {
        final JsonObject named = handler.getAsJsonObject();
        for (final String name : List.copyOf(named.keySet())) {
          if (name.endsWith(".Encryptor")) {
            named.addProperty(name, resource);
            placed = true;
          }
        }
      }
    }
    return placed;
  }

  private static JsonObject json(final Path file) throws IOException {
    return JsonParser.parseString(Files.readString(file)).getAsJsonObject();
  }

  // ------------------------------------------------------------------------------------ archive

  /**
   * Packs a member with its empty directories, which a resource needs; the same files give the same
   * archive.
   */
  static void pack(final Path directory, final Path archive) throws IOException {
    try (OutputStream file = Files.newOutputStream(archive); ZipOutputStream out = new ZipOutputStream(file)) {
      out.setLevel(9);
      for (final String name : directories(directory)) {
        final ZipEntry entry = new ZipEntry(name + '/');
        entry.setTimeLocal(ARCHIVE_TIME);
        out.putNextEntry(entry);
        out.closeEntry();
      }
      for (final String name : files(directory)) {
        final ZipEntry entry = new ZipEntry(name);
        entry.setTimeLocal(ARCHIVE_TIME);
        out.putNextEntry(entry);
        Files.copy(directory.resolve(name), out);
        out.closeEntry();
      }
    }
  }

  /** Unpacks an archive into a directory that does not exist yet. */
  static void unpack(final Path archive, final Path directory) throws IOException {
    final Path root = Files.createDirectories(directory).toAbsolutePath().normalize();
    try (InputStream file = Files.newInputStream(archive); ZipInputStream in = new ZipInputStream(file)) {
      for (ZipEntry entry = in.getNextEntry(); entry != null; entry = in.getNextEntry()) {
        final Path target = root.resolve(entry.getName()).normalize();
        if (!target.startsWith(root)) {
          throw new IOException("Not a file of a member: " + entry.getName());
        }
        if (entry.isDirectory()) {
          Files.createDirectories(target);
        } else {
          Files.copy(in, target);
        }
      }
    }
  }

  /** The archives of a release and their digests, as {@value #SUMS} lists them. */
  static SortedMap<String, String> sums(final Path release) throws IOException {
    final SortedMap<String, String> sums = new TreeMap<>();
    for (final String line : Files.readAllLines(release.resolve(SUMS))) {
      final String[] columns = line.split(" {2}", 2);
      if (columns.length != 2 || sums.put(columns[1], columns[0]) != null) {
        throw new IOException("Not a line of " + SUMS + ": " + line);
      }
    }
    return sums;
  }

  /** The archives below {@code release} and their digests as they are now. */
  static SortedMap<String, String> actualSums(final Path release) throws IOException {
    final SortedMap<String, String> sums = new TreeMap<>();
    for (final String name : files(release)) {
      if (!name.equals(SUMS)) {
        sums.put(name, sha256(Files.readAllBytes(release.resolve(name))));
      }
    }
    return sums;
  }

  static void writeSums(final Path release) throws IOException {
    final StringBuilder lines = new StringBuilder();
    actualSums(release).forEach((name, sum) -> lines.append(sum).append("  ").append(name).append('\n'));
    Files.writeString(release.resolve(SUMS), lines);
  }

  // -------------------------------------------------------------------------------------- files

  /**
   * The files below a directory as sorted paths with slashes; the lock of an open database is not
   * part of it.
   */
  static List<String> files(final Path directory) throws IOException {
    try (Stream<Path> files = Files.walk(Objects.requireNonNull(directory))) {
      return files.filter(file -> Files.isRegularFile(file) && !file.getFileName().toString().equals(LOCK))
                  .map(file -> directory.relativize(file).toString().replace('\\', '/'))
                  .sorted()
                  .toList();
    }
  }

  /**
   * The directories below a directory as sorted paths with slashes, each behind the one it lies in.
   */
  private static List<String> directories(final Path directory) throws IOException {
    try (Stream<Path> files = Files.walk(directory)) {
      return files.filter(file -> !file.equals(directory) && Files.isDirectory(file))
                  .map(file -> directory.relativize(file).toString().replace('\\', '/'))
                  .sorted()
                  .toList();
    }
  }

  static void delete(final Path directory) throws IOException {
    Files.walkFileTree(directory, new SimpleFileVisitor<>() {
      @Override
      public FileVisitResult visitFile(final Path file, final BasicFileAttributes attributes) throws IOException {
        Files.delete(file);
        return FileVisitResult.CONTINUE;
      }

      @Override
      public FileVisitResult postVisitDirectory(final Path visited, final IOException failure) throws IOException {
        if (failure != null) {
          throw failure;
        }
        Files.delete(visited);
        return FileVisitResult.CONTINUE;
      }
    });
  }

  static String sha256(final String text) {
    return sha256(text.getBytes(StandardCharsets.UTF_8));
  }

  static String sha256(final byte[] bytes) {
    return HexFormat.of().formatHex(sha256().digest(bytes));
  }

  static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
