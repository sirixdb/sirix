/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.PageConstants;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.TreeSet;
import java.util.function.LongFunction;

/**
 * Every index that lives in a HOT trie, behind one small mutation and read contract, so that a rule
 * about HOT writes can be tested against all of them.
 *
 * <p>
 * An entry has a non-negative {@code id} (which key) and a payload in {@code [0, 255]}. The posting
 * indexes (path, name, CAS, valid time) hold a set of payloads per id, the others the payload put
 * last. {@link #readable} renders what a reader finds, so a model is a map from id to a sorted set.
 * The vector index is absent because it stores its graph in the keyed trie, not in a HOT trie.
 * </p>
 */
enum HOTIndexKind {
  PATH(IndexType.PATH, true) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      final HOTLongIndexWriter writer = HOTLongIndexWriter.create(engine, IndexType.PATH, 0);
      return new Writer(writer) {
        @Override
        void put(final long id, final int payload) {
          writer.indexNodeKey(id, payload);
        }

        @Override
        void remove(final long id, final int payload) {
          writer.remove(id, payload);
        }
      };
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return render(HOTLongIndexReader.create(reader, IndexType.PATH, 0).get(id, SearchMode.EQUAL));
    }
  },
  NAME(IndexType.NAME, true) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      return postings(engine, IndexType.NAME, PageConstants.JSON_NAME_INDEX_OFFSET, NameKeySerializer.INSTANCE,
          HOTIndexKind::nameKey);
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return render(HOTIndexReader
                                  .create(reader, NameKeySerializer.INSTANCE, IndexType.NAME,
                                      PageConstants.JSON_NAME_INDEX_OFFSET)
                                  .get(nameKey(id), SearchMode.EQUAL));
    }
  },
  CAS(IndexType.CAS, true) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      return postings(engine, IndexType.CAS, 0, CASKeySerializer.INSTANCE, HOTIndexKind::casKey);
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return render(
          HOTIndexReader.create(reader, CASKeySerializer.INSTANCE, IndexType.CAS, 0).get(casKey(id), SearchMode.EQUAL));
    }
  },
  VALID_TIME(IndexType.VALIDTIME, true) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      return postings(engine, IndexType.VALIDTIME, 0, ValidTimeKeySerializer.INSTANCE, HOTIndexKind::validTimeKey);
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return render(HOTIndexReader.create(reader, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0)
                                  .get(validTimeKey(id), SearchMode.EQUAL));
    }
  },
  PROJECTION(IndexType.PROJECTION, false) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(engine, 0);
      return new Writer(storage) {
        @Override
        void put(final long id, final int payload) {
          storage.putBlob(slot(id), blob(id, payload));
        }

        @Override
        void remove(final long id, final int payload) {
          storage.tombstoneBlob(slot(id));
        }
      };
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return renderRaw(ProjectionIndexHOTStorage.readBlob(reader, 0, slot(id)));
    }

    private long slot(final long id) {
      return (1L << 20) + (id & 0xFFFFFFFL);
    }

    /** Every eighth id is too long for its slot and hangs a segment page off the leaf. */
    private byte[] blob(final long id, final int payload) {
      final byte[] bytes = new byte[(id & 7) == 0
          ? 700
          : 24];
      Arrays.fill(bytes, (byte) payload);
      return bytes;
    }
  },
  TEMPORAL_AGGREGATE(IndexType.TEMPORAL_AGGREGATE, false) {
    @Override
    Writer open(final StorageEngineWriter engine) {
      final TemporalAggregateStorage storage = new TemporalAggregateStorage(engine, 0);
      return new Writer(storage) {
        @Override
        void put(final long id, final int payload) {
          final byte[] value = new byte[24];
          Arrays.fill(value, (byte) payload);
          storage.put(rawKey(id), value);
        }

        @Override
        void remove(final long id, final int payload) {
          storage.put(rawKey(id), new byte[0]);
        }

        @Override
        public void close() {
          storage.close();
        }
      };
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      return renderRaw(readRaw(reader, root(reader), rawKey(id)));
    }

    private byte[] rawKey(final long id) {
      return ByteBuffer.allocate(9).put((byte) 2).putLong(id).array();
    }
  },
  CHANGE_LOG(IndexType.CHANGE_LOG, false) {
    private static final int COLUMNS = 9;

    @Override
    Writer open(final StorageEngineWriter engine) {
      final ChangeLogStorage storage = new ChangeLogStorage(engine, 0);
      final byte[] kinds = new byte[COLUMNS];
      Arrays.fill(kinds, ChangeLogSlab.LONG);
      storage.initialize(1, kinds);
      return new Writer(storage) {
        @Override
        void put(final long id, final int payload) {
          final ChangeLogSlab.Row row = new ChangeLogSlab.Row(true, COLUMNS);
          row.flags[COLUMNS - 1] = ChangeLogSlab.UNREPRESENTABLE;
          for (int bit = 0; bit < 8; bit++) {
            row.flags[bit] = (payload >>> bit & 1) != 0
                ? ChangeLogSlab.NON_INTEGRAL
                : 0;
          }
          storage.provenance(id, row);
        }

        @Override
        void remove(final long id, final int payload) {
          storage.provenance(id, null);
        }

        @Override
        public void close() {
          storage.close();
        }
      };
    }

    @Override
    @Nullable
    String read(final StorageEngineReader reader, final long id) {
      final PageReference root = root(reader);
      final byte[] extent = readRaw(reader, root, rawKey(id, -1));
      if (extent == null || extent.length == 0) {
        return null;
      }
      final byte[] flags = Objects.requireNonNull(readRaw(reader, root, rawKey(id, 0)));
      int payload = 0;
      for (int bit = 0; bit < 8; bit++) {
        if (flags[bit + 1] == ChangeLogSlab.NON_INTEGRAL) {
          payload |= 1 << bit;
        }
      }
      return "[" + payload + "]";
    }

    private byte[] rawKey(final long id, final int chunk) {
      return ByteBuffer.allocate(13).put((byte) 1).putLong(id).putInt(chunk).array();
    }
  };

  /** One open writer of an index; it is bound to one transaction and closed before the commit. */
  abstract static class Writer implements AutoCloseable {
    private final AbstractHOTIndexWriter<?> trie;

    Writer(final AbstractHOTIndexWriter<?> trie) {
      this.trie = trie;
    }

    AbstractHOTIndexWriter<?> trie() {
      return trie;
    }

    abstract void put(long id, int payload);

    abstract void remove(long id, int payload);

    @Override
    public void close() {}
  }

  final IndexType indexType;
  /** Whether an id holds a set of payloads instead of the one put last. */
  final boolean postings;

  HOTIndexKind(final IndexType indexType, final boolean postings) {
    this.indexType = indexType;
    this.postings = postings;
  }

  abstract Writer open(StorageEngineWriter engine);

  /** What a committed revision holds for {@code id}, as {@link #readable} renders a model entry. */
  abstract @Nullable String read(StorageEngineReader reader, long id);

  static @Nullable String readable(final @Nullable TreeSet<Integer> payloads) {
    return payloads == null || payloads.isEmpty()
        ? null
        : payloads.toString();
  }

  /** The root reference of this index in the reader's revision, or {@code null} without the index. */
  @Nullable
  PageReference root(final StorageEngineReader reader) {
    return switch (this) {
      case TEMPORAL_AGGREGATE -> {
        final var page = reader.getTemporalAggregateIndexPage(reader.getActualRevisionRootPage());
        yield page == null
            ? null
            : page.getIndexReference(0);
      }
      case CHANGE_LOG -> {
        final var page = reader.getChangeLogIndexPage(reader.getActualRevisionRootPage());
        yield page == null
            ? null
            : page.getIndexReference(0);
      }
      default -> HOTInvariantValidator.resolveRootRef(reader, indexType, this == NAME
          ? PageConstants.JSON_NAME_INDEX_OFFSET
          : 0);
    };
  }

  private static CASValue casKey(final long id) {
    return new CASValue(new Str("value-" + Long.toHexString(id)), Type.STR, 1 + (id & 1));
  }

  private static QNm nameKey(final long id) {
    return new QNm("name-" + Long.toHexString(id));
  }

  private static ValidTimeKey validTimeKey(final long id) {
    return new ValidTimeKey((byte) (id & 1), id >>> 12, id >>> 1 & 0x7FF);
  }

  /**
   * A writer which keeps a few postings on a page of their own already, where others wait for more of
   * them: such a page may be found smaller than a writer would make it.
   */
  Writer openWithSmallPostingPages(final StorageEngineWriter engine) {
    return switch (this) {
      case CAS -> postings(HOTIndexWriter.create(engine, CASKeySerializer.INSTANCE, IndexType.CAS, 0, 16, 2),
          HOTIndexKind::casKey);
      case VALID_TIME ->
        postings(HOTIndexWriter.create(engine, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0, 16, 2),
            HOTIndexKind::validTimeKey);
      default -> throw new IllegalStateException(this + " keeps no postings on a page of their own");
    };
  }

  private static <K extends Comparable<? super K>> Writer postings(final StorageEngineWriter engine,
      final IndexType indexType, final int indexNumber, final HOTKeySerializer<K> serializer,
      final LongFunction<K> key) {
    return postings(HOTIndexWriter.create(engine, serializer, indexType, indexNumber), key);
  }

  private static <K extends Comparable<? super K>> Writer postings(final HOTIndexWriter<K> writer,
      final LongFunction<K> key) {
    return new Writer(writer) {
      @Override
      void put(final long id, final int payload) {
        writer.indexNodeKey(key.apply(id), payload);
      }

      @Override
      void remove(final long id, final int payload) {
        writer.remove(key.apply(id), payload);
      }
    };
  }

  private static @Nullable String render(final @Nullable NodeReferences references) {
    return references == null || references.toSortedArray().length == 0
        ? null
        : Arrays.toString(references.toSortedArray());
  }

  private static @Nullable String renderRaw(final byte @Nullable [] value) {
    return value == null || value.length == 0
        ? null
        : "[" + Byte.toUnsignedInt(value[value.length - 1]) + "]";
  }

  /**
   * The value of {@code key}, copied. The slice a trie reader answers with views a leaf that eviction
   * may take at any time, so a copy counts only once the reader confirms the leaf was still there.
   */
  private static byte @Nullable [] readRaw(final StorageEngineReader reader, final @Nullable PageReference root,
      final byte[] key) {
    if (root == null) {
      return null;
    }
    try (HOTTrieReader trie = new HOTTrieReader(reader)) {
      while (true) {
        final MemorySegment value = trie.get(root, key);
        if (value == null) {
          return null;
        }
        final byte[] copy = value.toArray(ValueLayout.JAVA_BYTE);
        if (trie.validateCurrentLeaf()) {
          return copy;
        }
      }
    }
  }
}
