/**
 * Copyright (c) 2022, Sirix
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
package io.sirix.io.bytepipe;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;
import io.sirix.exception.SirixIOException;

import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

/**
 * The byte handlers a resource can persist, and the names the format gives them (CONF-113). The
 * names are fixed for ever; the classes behind them are not part of the format and are never looked
 * up by a name that stands in a file.
 */
public enum ByteHandlerKind {
  /** A zlib stream. */
  DEFLATE("deflate"),

  /** An LZ4 block. */
  LZ4("lz4"),

  /** An encrypted stream, whose key lies in the resource itself or in one the caller named. */
  ENCRYPTOR("encryptor");

  private final String formatName;

  ByteHandlerKind(final String formatName) {
    this.formatName = formatName;
  }

  /** The name that stands in the settings of a resource. */
  public String formatName() {
    return formatName;
  }

  /**
   * The kind of a handler.
   *
   * @throws SirixIOException if the format has no name for the handler
   */
  public static ByteHandlerKind of(final ByteHandler handler) {
    return switch (requireNonNull(handler)) {
      case DeflateCompressor _ -> DEFLATE;
      case FFILz4Compressor _ -> LZ4;
      case Encryptor _ -> ENCRYPTOR;
      default -> throw new SirixIOException(
          "The format has no name for the byte handler " + handler.getClass().getName() + ", so it cannot be stored");
    };
  }

  /**
   * Write one handler as an element of the settings member.
   *
   * @param handler the handler
   * @param keyResource the resource that holds the key of an encryptor unless the caller named
   *        another
   * @param writer positioned inside the array
   */
  public static void write(final ByteHandler handler, final Path keyResource, final JsonWriter writer)
      throws IOException {
    final ByteHandlerKind kind = of(handler);
    if (handler instanceof Encryptor encryptor && !isSamePath(encryptor.getResourcePath(), keyResource)) {
      writer.beginObject();
      writer.name(kind.formatName).value(encryptor.getResourcePath().toString());
      writer.endObject();
    } else {
      writer.value(kind.formatName);
    }
  }

  /**
   * Read one handler.
   *
   * @param reader positioned at an element of the array
   * @param keyResource the resource that holds the key of an encryptor that names none
   * @param member the settings file and member, for the message of a refusal
   * @return a new handler
   * @throws SirixIOException if the element is not one this format defines
   */
  public static ByteHandler read(final JsonReader reader, final Path keyResource, final String member)
      throws IOException {
    final JsonToken token = reader.peek();
    if (token == JsonToken.STRING) {
      final String name = reader.nextString();
      if (DEFLATE.formatName.equals(name)) {
        return new DeflateCompressor();
      }
      if (LZ4.formatName.equals(name)) {
        return new FFILz4Compressor();
      }
      if (ENCRYPTOR.formatName.equals(name)) {
        return new Encryptor(keyResource);
      }
      throw new SirixIOException(member + ": unknown byte handler '" + name + "'");
    }
    if (token != JsonToken.BEGIN_OBJECT) {
      throw new SirixIOException(member + ": expected the name of a byte handler but found " + token);
    }
    reader.beginObject();
    final String name = reader.peek() == JsonToken.NAME
        ? reader.nextName()
        : "";
    if (!ENCRYPTOR.formatName.equals(name) || reader.peek() != JsonToken.STRING) {
      throw new SirixIOException(member + ": only '" + ENCRYPTOR.formatName
          + "' takes a value, the directory that holds its key, not '" + name + "' with " + reader.peek());
    }
    final ByteHandler handler;
    final String directory = reader.nextString();
    try {
      handler = new Encryptor(Path.of(directory));
    } catch (final InvalidPathException invalid) {
      throw new SirixIOException(member + ": '" + directory + "' is not a directory name", invalid);
    }
    if (reader.hasNext()) {
      throw new SirixIOException(member + ": unknown member '" + reader.nextName() + "' of a byte handler");
    }
    reader.endObject();
    return handler;
  }

  private static boolean isSamePath(final Path first, final Path second) {
    return first.toAbsolutePath().normalize().equals(second.toAbsolutePath().normalize());
  }
}
