/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import org.jspecify.annotations.Nullable;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The rows of a query whose order the language leaves open, once by the interpreter and once by the
 * chain a user gets, which picks its own executor. Every item is one serialized string and the list
 * is sorted, so two answers are equal exactly when they hold the same rows equally often.
 */
final class QryRows {

  /** Prefix of the single row that stands for a query error; the error code follows. */
  static final String ERROR = "error ";

  private QryRows() {}

  /** The answer of the generic pipeline: no executor installed and none looked up. */
  static List<String> interpreter(final QryFixture fixture, final String query) throws Exception {
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      return rows(chain, ctx, query);
    }
  }

  /** The answer of the ordinary compile chain, which wires the vectorized executor itself. */
  static List<String> wired(final QryFixture fixture, final String query) throws Exception {
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return rows(chain, ctx, query);
    }
  }

  /** Runs one updating query, which applies its changes once and commits them as one new revision. */
  static void update(final QryFixture fixture, final String query) throws Exception {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      new Query(chain, query).evaluate(ctx);
    }
  }

  /**
   * The answers of the ordinary compile chain to several queries, one after the other on a store that
   * stays open, as a server keeps it: what one query remembers is there for the next one. An updating
   * query applies its changes and commits them.
   */
  static List<List<String>> wiredOnOneStore(final QryFixture fixture, final List<String> queries) throws Exception {
    final List<List<String>> answers = new ArrayList<>(queries.size());
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      for (final String query : queries) {
        answers.add(rows(chain, ctx, query));
      }
    }
    return answers;
  }

  /** The answer of {@code chain}, or the code of its error. */
  static List<String> rows(final SirixCompileChain chain, final SirixQueryContext ctx, final String query) {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    try {
      return texts(new Query(chain, query).evaluate(ctx));
    } catch (final QueryException e) {
      return List.of(ERROR + e.getCode());
    }
  }

  /** The items of {@code result} as sorted texts; none for an empty sequence. */
  static List<String> texts(final @Nullable Sequence result) {
    final List<String> rows = unsortedTexts(result);
    Collections.sort(rows);
    return rows;
  }

  /** The items of {@code result} as texts in their order; none for an empty sequence. */
  static List<String> unsortedTexts(final @Nullable Sequence result) {
    final List<String> rows = new ArrayList<>();
    if (result == null) {
      return rows;
    }
    try (Iter items = result.iterate()) {
      for (Item item = items.next(); item != null; item = items.next()) {
        final StringWriter text = new StringWriter();
        try (PrintWriter out = new PrintWriter(text)) {
          new StringSerializer(out).serialize(item);
        }
        rows.add(text.toString());
      }
    }
    return rows;
  }
}
