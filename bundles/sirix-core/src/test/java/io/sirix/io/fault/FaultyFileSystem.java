/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import org.jspecify.annotations.Nullable;

import java.io.File;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessMode;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardOpenOption;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.UserPrincipalLookupService;
import java.nio.file.spi.FileSystemProvider;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * The real file system with a fault in it ({@code spec: TXN-706}).
 *
 * <p>
 * A database opened below {@link #path(Path)} runs on the operating system's files, but every
 * operation that changes a file or a directory passes here first: each {@code write}, truncation
 * and force, and each creation, rename and removal of a name. They are numbered from 1 in the order
 * in which they are issued since {@link #arm}. That is every write of a commit, whoever issues it:
 * the storage through its channels, the recovery marker, the index catalogue, the diff file.
 *
 * <p>
 * Only the settings files escape, because the engine writes them through {@code java.io} streams.
 * No commit writes them.
 *
 * <p>
 * A force is numbered and can fail like every other operation, but one that works does not reach
 * the device. The tests ask what the files hold after a failure of the storage, not after a loss of
 * power, and every process of the machine sees the bytes of a file with and without the force.
 */
public final class FaultyFileSystem extends FileSystem {

  /** What the operation with the armed number does. */
  public enum Fault {
    /** It fails and changes nothing; the operations after it work. */
    REFUSED,
    /**
     * A write stores the first half of its bytes and reports that, which is how a full disk first
     * shows; the attempt to write the rest fails. Every other operation fails as {@link #REFUSED}.
     */
    CUT_SHORT,
    /**
     * From this operation on the disk is full until {@link #free()}: the write is cut short, and each
     * later write and creation fails. Forces, renames, truncations and removals work.
     */
    DISK_FULL,
    /**
     * A write stores one byte and reports that, and everything after it works. A caller that heeds what
     * {@code write} returns completes; this is no failure.
     */
    SPLIT
  }

  /** The injected failure. */
  public static final class InjectedFailure extends IOException {
    private static final long serialVersionUID = 1L;

    InjectedFailure(final String message) {
      super(message);
    }
  }

  private enum Kind {
    WRITE, TRUNCATE, FORCE, CREATE, MOVE, DELETE
  }

  private final FileSystem delegate;

  private final Provider provider;

  private final List<String> trace = new ArrayList<>();

  private int operations;

  private int armed;

  private @Nullable Fault fault;

  private boolean restFails;

  private boolean full;

  private @Nullable String fired;

  /** Creates a file system without a fault over the default one. */
  public FaultyFileSystem() {
    delegate = Path.of("").getFileSystem();
    provider = new Provider(delegate.provider());
  }

  /**
   * The path in this file system.
   *
   * @param real a path of the default file system
   * @return the same path, whose operations pass through this file system
   */
  public Path path(final Path real) {
    return new FaultyPath(requireNonNull(real, "real"));
  }

  /**
   * Restarts the numbering and arms one operation.
   *
   * @param operation the operation to fail, counted from 1; {@code 0} arms none
   * @param kind what it does
   */
  public synchronized void arm(final int operation, final Fault kind) {
    operations = 0;
    armed = operation;
    fault = requireNonNull(kind);
    restFails = false;
    full = false;
    fired = null;
    trace.clear();
  }

  /** Ends the fault: space is free again. The numbering goes on. */
  public synchronized void free() {
    armed = 0;
    restFails = false;
    full = false;
  }

  /**
   * The operations since {@link #arm}.
   *
   * @return one line for each, starting with its number
   */
  public synchronized List<String> trace() {
    return List.copyOf(trace);
  }

  /**
   * The operation that was failed.
   *
   * @return its description, or {@code null} if the armed operation was not reached
   */
  public synchronized @Nullable String fired() {
    return fired;
  }

  /**
   * Accounts for one operation.
   *
   * @return the number of bytes a write may store
   */
  private synchronized int admit(final Kind kind, final Path file, final int bytes) throws IOException {
    operations++;
    final String description = operations + ": " + kind + " " + file.getFileName();
    trace.add(description);
    if (kind == Kind.WRITE && restFails) {
      restFails = false;
      throw new InjectedFailure("No space left on device (injected, rest of " + fired + ")");
    }
    if (full && (kind == Kind.WRITE || kind == Kind.CREATE)) {
      throw new InjectedFailure("No space left on device (injected, full since " + fired + ")");
    }
    if (operations != armed) {
      return bytes;
    }
    fired = description;
    if (fault == Fault.SPLIT) {
      return Math.min(bytes, 1);
    }
    full = fault == Fault.DISK_FULL;
    if (fault == Fault.REFUSED || kind != Kind.WRITE || bytes < 2) {
      throw new InjectedFailure("No space left on device (injected, " + description + ")");
    }
    restFails = !full;
    return bytes / 2;
  }

  private void change(final Kind kind, final Path file) throws IOException {
    admit(kind, file, 0);
  }

  private static Path real(final Path path) {
    return path instanceof final FaultyPath faulty
        ? faulty.real
        : path;
  }

  private Path wrap(final Path real) {
    return new FaultyPath(real);
  }

  @Override
  public FileSystemProvider provider() {
    return provider;
  }

  @Override
  public void close() {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean isOpen() {
    return true;
  }

  @Override
  public boolean isReadOnly() {
    return false;
  }

  @Override
  public String getSeparator() {
    return delegate.getSeparator();
  }

  @Override
  public Iterable<Path> getRootDirectories() {
    final List<Path> roots = new ArrayList<>();
    delegate.getRootDirectories().forEach(root -> roots.add(wrap(root)));
    return roots;
  }

  @Override
  public Iterable<FileStore> getFileStores() {
    return delegate.getFileStores();
  }

  @Override
  public Set<String> supportedFileAttributeViews() {
    return delegate.supportedFileAttributeViews();
  }

  @Override
  public Path getPath(final String first, final String... more) {
    return wrap(delegate.getPath(first, more));
  }

  @Override
  public PathMatcher getPathMatcher(final String syntaxAndPattern) {
    final PathMatcher matcher = delegate.getPathMatcher(syntaxAndPattern);
    return path -> matcher.matches(real(path));
  }

  @Override
  public UserPrincipalLookupService getUserPrincipalLookupService() {
    return delegate.getUserPrincipalLookupService();
  }

  @Override
  public WatchService newWatchService() {
    throw new UnsupportedOperationException();
  }

  private final class FaultyPath implements Path {

    private final Path real;

    private FaultyPath(final Path real) {
      this.real = real(real);
    }

    @Override
    public FileSystem getFileSystem() {
      return FaultyFileSystem.this;
    }

    @Override
    public boolean isAbsolute() {
      return real.isAbsolute();
    }

    private @Nullable Path wrapped(final @Nullable Path path) {
      return path == null
          ? null
          : wrap(path);
    }

    @Override
    public Path getRoot() {
      return wrapped(real.getRoot());
    }

    @Override
    public Path getFileName() {
      return wrapped(real.getFileName());
    }

    @Override
    public Path getParent() {
      return wrapped(real.getParent());
    }

    @Override
    public int getNameCount() {
      return real.getNameCount();
    }

    @Override
    public Path getName(final int index) {
      return wrap(real.getName(index));
    }

    @Override
    public Path subpath(final int beginIndex, final int endIndex) {
      return wrap(real.subpath(beginIndex, endIndex));
    }

    @Override
    public boolean startsWith(final Path other) {
      return real.startsWith(real(other));
    }

    @Override
    public boolean endsWith(final Path other) {
      return real.endsWith(real(other));
    }

    @Override
    public Path normalize() {
      return wrap(real.normalize());
    }

    @Override
    public Path resolve(final Path other) {
      return wrap(real.resolve(real(other)));
    }

    @Override
    public Path relativize(final Path other) {
      return wrap(real.relativize(real(other)));
    }

    @Override
    public URI toUri() {
      return real.toUri();
    }

    @Override
    public Path toAbsolutePath() {
      return wrap(real.toAbsolutePath());
    }

    @Override
    public Path toRealPath(final LinkOption... options) throws IOException {
      return wrap(real.toRealPath(options));
    }

    @Override
    public File toFile() {
      return real.toFile();
    }

    @Override
    public WatchKey register(final WatchService watcher, final WatchEvent.Kind<?>[] events,
        final WatchEvent.Modifier... modifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int compareTo(final Path other) {
      return real.compareTo(real(other));
    }

    @Override
    public boolean equals(final Object other) {
      return other instanceof final FaultyPath path && real.equals(path.real);
    }

    @Override
    public int hashCode() {
      return real.hashCode();
    }

    @Override
    public String toString() {
      return real.toString();
    }
  }

  private final class Provider extends FileSystemProvider {

    private final FileSystemProvider files;

    private Provider(final FileSystemProvider files) {
      this.files = files;
    }

    @Override
    public String getScheme() {
      return "faulty";
    }

    @Override
    public FileSystem newFileSystem(final URI uri, final Map<String, ?> env) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileSystem getFileSystem(final URI uri) {
      return FaultyFileSystem.this;
    }

    @Override
    public Path getPath(final URI uri) {
      return wrap(files.getPath(uri));
    }

    @Override
    public FileChannel newFileChannel(final Path path, final Set<? extends OpenOption> options,
        final FileAttribute<?>... attributes) throws IOException {
      final Path file = real(path);
      if ((options.contains(StandardOpenOption.CREATE) || options.contains(StandardOpenOption.CREATE_NEW))
          && Files.notExists(file)) {
        change(Kind.CREATE, file);
      }
      final Set<OpenOption> buffered = new HashSet<>(options);
      // A write of such a channel is a write and a force in one; see the note on forces above.
      buffered.removeAll(List.of(StandardOpenOption.DSYNC, StandardOpenOption.SYNC));
      return new FaultyChannel(file, files.newFileChannel(file, buffered, attributes));
    }

    @Override
    public SeekableByteChannel newByteChannel(final Path path, final Set<? extends OpenOption> options,
        final FileAttribute<?>... attributes) throws IOException {
      return newFileChannel(path, options, attributes);
    }

    @Override
    public DirectoryStream<Path> newDirectoryStream(final Path directory,
        final DirectoryStream.Filter<? super Path> filter) throws IOException {
      final DirectoryStream<Path> entries =
          files.newDirectoryStream(real(directory), entry -> filter.accept(wrap(entry)));
      return new DirectoryStream<>() {
        @Override
        public Iterator<Path> iterator() {
          final Iterator<Path> iterator = entries.iterator();
          return new Iterator<>() {
            @Override
            public boolean hasNext() {
              return iterator.hasNext();
            }

            @Override
            public Path next() {
              return wrap(iterator.next());
            }
          };
        }

        @Override
        public void close() throws IOException {
          entries.close();
        }
      };
    }

    @Override
    public void createDirectory(final Path directory, final FileAttribute<?>... attributes) throws IOException {
      if (Files.notExists(real(directory))) {
        change(Kind.CREATE, real(directory));
      }
      files.createDirectory(real(directory), attributes);
    }

    @Override
    public void delete(final Path path) throws IOException {
      if (Files.exists(real(path))) {
        change(Kind.DELETE, real(path));
      }
      files.delete(real(path));
    }

    @Override
    public void copy(final Path source, final Path target, final CopyOption... options) throws IOException {
      change(Kind.CREATE, real(target));
      files.copy(real(source), real(target), options);
    }

    @Override
    public void move(final Path source, final Path target, final CopyOption... options) throws IOException {
      change(Kind.MOVE, real(target));
      files.move(real(source), real(target), options);
    }

    @Override
    public boolean isSameFile(final Path path, final Path other) throws IOException {
      return files.isSameFile(real(path), real(other));
    }

    @Override
    public boolean isHidden(final Path path) throws IOException {
      return files.isHidden(real(path));
    }

    @Override
    public FileStore getFileStore(final Path path) throws IOException {
      return files.getFileStore(real(path));
    }

    /** Without this, the engine's many questions for a missing file would each cost an exception. */
    @Override
    public boolean exists(final Path path, final LinkOption... options) {
      return files.exists(real(path), options);
    }

    @Override
    public void checkAccess(final Path path, final AccessMode... modes) throws IOException {
      files.checkAccess(real(path), modes);
    }

    @Override
    public <V extends FileAttributeView> V getFileAttributeView(final Path path, final Class<V> type,
        final LinkOption... options) {
      return files.getFileAttributeView(real(path), type, options);
    }

    @Override
    public <A extends BasicFileAttributes> A readAttributes(final Path path, final Class<A> type,
        final LinkOption... options) throws IOException {
      return files.readAttributes(real(path), type, options);
    }

    @Override
    public Map<String, Object> readAttributes(final Path path, final String attributes, final LinkOption... options)
        throws IOException {
      return files.readAttributes(real(path), attributes, options);
    }

    @Override
    public void setAttribute(final Path path, final String attribute, final Object value, final LinkOption... options)
        throws IOException {
      files.setAttribute(real(path), attribute, value, options);
    }
  }

  private final class FaultyChannel extends FileChannel {

    private final Path file;

    private final FileChannel channel;

    private FaultyChannel(final Path file, final FileChannel channel) {
      this.file = file;
      this.channel = channel;
    }

    @Override
    public int write(final ByteBuffer source) throws IOException {
      final int limit = source.limit();
      try {
        source.limit(source.position() + admit(Kind.WRITE, file, source.remaining()));
        return channel.write(source);
      } finally {
        source.limit(limit);
      }
    }

    @Override
    public int write(final ByteBuffer source, final long position) throws IOException {
      final int limit = source.limit();
      try {
        source.limit(source.position() + admit(Kind.WRITE, file, source.remaining()));
        return channel.write(source, position);
      } finally {
        source.limit(limit);
      }
    }

    @Override
    public long write(final ByteBuffer[] sources, final int offset, final int length) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileChannel truncate(final long size) throws IOException {
      change(Kind.TRUNCATE, file);
      channel.truncate(size);
      return this;
    }

    @Override
    public void force(final boolean metaData) throws IOException {
      change(Kind.FORCE, file);
      if (!channel.isOpen()) {
        throw new ClosedChannelException();
      }
    }

    @Override
    public long transferFrom(final ReadableByteChannel source, final long position, final long count) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int read(final ByteBuffer target) throws IOException {
      return channel.read(target);
    }

    @Override
    public long read(final ByteBuffer[] targets, final int offset, final int length) throws IOException {
      return channel.read(targets, offset, length);
    }

    @Override
    public int read(final ByteBuffer target, final long position) throws IOException {
      return channel.read(target, position);
    }

    @Override
    public long position() throws IOException {
      return channel.position();
    }

    @Override
    public FileChannel position(final long newPosition) throws IOException {
      channel.position(newPosition);
      return this;
    }

    @Override
    public long size() throws IOException {
      return channel.size();
    }

    @Override
    public long transferTo(final long position, final long count, final WritableByteChannel target) throws IOException {
      return channel.transferTo(position, count, target);
    }

    @Override
    public MappedByteBuffer map(final MapMode mode, final long position, final long size) throws IOException {
      return channel.map(mode, position, size);
    }

    @Override
    public MemorySegment map(final MapMode mode, final long offset, final long size, final Arena arena)
        throws IOException {
      return channel.map(mode, offset, size, arena);
    }

    @Override
    public FileLock lock(final long position, final long size, final boolean shared) throws IOException {
      return channel.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(final long position, final long size, final boolean shared) throws IOException {
      return channel.tryLock(position, size, shared);
    }

    @Override
    protected void implCloseChannel() throws IOException {
      channel.close();
    }
  }
}
