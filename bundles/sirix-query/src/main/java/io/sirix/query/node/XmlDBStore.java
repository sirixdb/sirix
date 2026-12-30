/**
 * Copyright (c) 2018, Sirix
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.query.node;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.NodeStore;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.query.ImplicitRevisionResolver;

import java.time.Instant;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/**
 * Database store.
 *
 * @author Johannes Lichtenberger <a href="mailto:lichtenberger.johannes@gmail.com">mail</a>
 */
public interface XmlDBStore extends NodeStore, AutoCloseable {

  /**
   * The revision a selection reads when the query names none (QRY-801): the most recent one unless
   * this store was given another resolver.
   */
  default ImplicitRevisionResolver implicitRevisions() {
    return ImplicitRevisionResolver.MOST_RECENT;
  }

  /** Database path used to hold the mutation gate across creation/replacement and authorization. */
  default Path databaseDirectory(final String name) {
    return null;
  }


  @Override
  XmlDBCollection lookup(String name);

  /**
   * Create an empty database.
   *
   * <p>
   * Every {@code create} of a store creates a new database. It refuses a name that is taken, before
   * it reads its input, and a creation that fails leaves the name free (JAPI-311). To replace a
   * database, {@link #drop(String)} it first; to add a resource, {@link #lookup(String)} it and add
   * to it.
   *
   * @param name the name of the new database
   * @return the created collection
   * @throws DocumentException if the name is taken, or the filesystem refuses the creation
   */
  @Override
  XmlDBCollection create(String name);

  @Override
  XmlDBCollection create(String collName, NodeSubtreeParser parser);

  XmlDBCollection create(String collName, NodeSubtreeParser parser, String commitMessage, Instant commitTimestamp);

  XmlDBCollection create(String collName, String optionalResourceName, NodeSubtreeParser parser);

  XmlDBCollection create(String collName, String optionalResourceName, NodeSubtreeParser parser, String commitMessage,
      Instant commitTimestamp);

  /**
   * Create a collection with one resource, created under the settings {@code options} chooses.
   *
   * @param collName the collection to create
   * @param optionalResourceName the resource name, or {@code null} for an automatic one
   * @param parser the document to store
   * @param options the validated choices of the call, commit metadata included
   * @return the created collection
   */
  XmlDBCollection create(String collName, @Nullable String optionalResourceName, NodeSubtreeParser parser,
      XmlStoreOptions options);

  @Override
  XmlDBCollection create(String collName, Stream<NodeSubtreeParser> parsers);

  /**
   * Create a collection with one automatically named resource per parser, each created under the
   * settings {@code options} chooses.
   *
   * @param collName the collection to create
   * @param parsers the documents to store
   * @param options the validated choices of the call
   * @return the created collection
   */
  XmlDBCollection create(String collName, Stream<NodeSubtreeParser> parsers, XmlStoreOptions options);

  @Override
  void drop(String name);

  @Override
  void makeDir(String path);

  @Override
  void close();
}
