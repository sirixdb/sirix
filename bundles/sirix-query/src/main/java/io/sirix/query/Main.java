/*
 * [New BSD License]
 * Copyright (c) 2011-2012, Brackit Project Team <info@brackit.org>
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the Brackit Project Team nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR
 * ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.query;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.access.ReadTransactionScope;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.query.shell.ShellHighlighter;
import io.sirix.query.shell.ShellOutput;
import io.sirix.query.shell.ShellPalette;
import io.sirix.query.shell.ShellPrompt;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.jdm.node.TemporalNodeCollection;
import io.brackit.query.util.io.URIHandler;
import io.sirix.utils.Utf8;
import com.google.gson.stream.JsonReader;

import java.io.ByteArrayOutputStream;
import java.io.Console;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.PrintStream;
import java.util.Objects;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.UserInterruptException;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.jline.utils.InfoCmp.Capability;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.jspecify.annotations.Nullable;

/**
 * @author Sebastian Baechle
 * @author Johannes Lichtenberger
 */

public final class Main {
  static {
    // As soon as one note on its set-up is a warning, for example because two jars hold a logback.xml,
    // Logback prints all of them on standard output, where the results go. It has to be told before
    // the first logger.
    if (System.getProperty("logback.configurationFile") == null
        && System.getProperty("logback.statusListenerClass") == null)
      System.setProperty("logback.statusListenerClass", "ch.qos.logback.core.status.NopStatusListener");
  }

  private static final Logger logger = LoggerFactory.getLogger(Main.class);
  private static final String USER_HOME = System.getProperty("user.home");
  private static final Path LOCATION = Paths.get(USER_HOME, "sirix-data");

  /**
   * The longest wait for the reads of a failed query, and for those that still run at the end
   * (QRY-806).
   */
  private static final Duration TASK_WAIT = Duration.ofSeconds(2);

  /** The option of JAPI-320 for the document of {@code -f}. */
  private static final String IGNORE_EXTERNAL_DEFINITIONS = "--ignore-external-definitions";

  private static final String XML_TYPE = "xml";

  private static final String JSON_TYPE = "json";

  private static final List<Option> options = initializeOptions();

  private Main() {
    // Prevent instantiation
  }

  public static void main(final String[] args) {
    final int status = run(args, System.console());
    if (status != 0)
      System.exit(status);
  }

  static int run(final String[] args, final @Nullable Console console) {
    Config config = new Config();
    final boolean succeeded;
    try {
      config = parseParams(args);
      final boolean tty = console != null && console.isTerminal();
      try (Terminal terminal = tty
          ? TerminalBuilder.builder().system(true).build()
          : null;
          Stores stores =
              new Stores(config, BasicXmlDBStore.newBuilder().build(), BasicJsonDBStore.newBuilder().build())) {
        config.terminal = terminal;
        final Integer colours = terminal == null
            ? null
            : terminal.getNumericCapability(Capability.max_colors);
        config.palette = ShellPalette.detect(tty, config.isSet("--no-color"), System.getenv(), colours == null
            ? 0
            : colours);
        config.output = new ShellOutput(config.palette, terminal == null
            ? outputWriter(System.out)
            : terminal.writer(), outputWriter(System.err));
        SirixQueryContext ctx = createQueryContext(stores.xml, stores.json, config);

        CompileChain compileChain = SirixCompileChain.createWithNodeAndJsonStore(stores.xml, stores.json);
        succeeded = executeUserQueries(config, compileChain, ctx);
      }
    } catch (Exception e) {
      if (e instanceof QueryException queryException) {
        handleQueryException(config, queryException);
      } else
        handleException(e);
      return -1;
    }
    // Reads that still run are named by now. The status also makes main end the process under them.
    return succeeded && !config.readsOutlastedSession
        ? 0
        : -1;
  }

  static PrintWriter outputWriter(final PrintStream stream) {
    Objects.requireNonNull(stream);
    // Preserve the original PrintStream encoding, including Windows console code pages.
    return new PrintWriter(stream, true, stream.charset());
  }

  private static SirixQueryContext createQueryContext(BasicXmlDBStore nodeStore, BasicJsonDBStore jsonStore,
      Config config) throws IOException, QueryException, URISyntaxException {
    SirixQueryContext ctx = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(nodeStore, jsonStore,
        SirixQueryContext.CommitStrategy.AUTO);
    loadDefaultDocument(config, ctx, nodeStore, jsonStore);
    return ctx;
  }

  /** Loads the document of {@code -f} as the type of {@code -fType} and makes it the context item. */
  // spec: QRY-807
  private static void loadDefaultDocument(final Config config, final QueryContext ctx, final BasicXmlDBStore nodeStore,
      final BasicJsonDBStore jsonStore) throws IOException, QueryException, URISyntaxException {
    final String type = config.isSet("-fType")
        ? config.getValue("-fType")
        : XML_TYPE;
    if (!XML_TYPE.equals(type) && !JSON_TYPE.equals(type)) {
      throw new IllegalArgumentException(
          "Unknown value of parameter -fType: '" + type + "'. It is " + XML_TYPE + " or " + JSON_TYPE + ".");
    }
    final String document = config.getValue("-f");
    if (document == null) {
      return;
    }
    final URI uri = locationOf(document);
    // The last segment: a path of its own would make the database of the file it is read from.
    final String path = uri.isOpaque()
        ? uri.getSchemeSpecificPart()
        : uri.getPath();
    final String name = path.substring(path.lastIndexOf('/') + 1);
    if (name.isEmpty()) {
      throw new IllegalArgumentException("Parameter -f names no document: '" + document + "'");
    }
    try (InputStream in = URIHandler.getInputStream(uri)) {
      if (JSON_TYPE.equals(type)) {
        final JsonDBCollection collection = jsonStore.create(name, Set.of(new JsonReader(Utf8.reader(in))));
        ctx.setContextItem(collection.getDocument());
      } else {
        final XmlLoadOptions loadOptions =
            XmlLoadOptions.DEFAULT.withIgnoreExternalDefinitions(config.isSet(IGNORE_EXTERNAL_DEFINITIONS));
        final TemporalNodeCollection<?> collection = nodeStore.create(name, new XmlDocumentParser(in, loadOptions));
        ctx.setContextItem(collection.getDocument());
      }
    }
  }

  /** A URI has a scheme of at least two letters; one letter is a drive of Windows. */
  private static URI locationOf(final String document) throws URISyntaxException {
    return document.matches("\\p{Alpha}[\\p{Alnum}+.-]+:.*")
        ? new URI(document)
        : Path.of(document).toUri();
  }

  /** Runs the requested queries; false when a query script had a failing query. */
  private static boolean executeUserQueries(Config config, CompileChain compileChain, SirixQueryContext ctx)
      throws IOException {
    if (config.isSet("-qf") && !"-".equals(config.getValue("-qf"))) {
      executeFileQuery(config, compileChain, ctx);
    } else if (config.isSet("-q")) {
      executeQuery(config, compileChain, ctx, config.getValue("-q"));
    } else if (config.isSet("-iq")) {
      executeInteractiveQuery(config, compileChain, ctx);
    } else if (config.isSet("-iqf")) {
      return executeQueryScript(config, compileChain, ctx);
    } else if (config.terminal != null) {
      // No query given and stdin is a terminal: start the interactive shell.
      // Piped input (e.g. `echo '1+1' | sirix-shell`) is still read as a single query below.
      executeInteractiveQuery(config, compileChain, ctx);
    } else {
      executeQuery(config, compileChain, ctx, readString());
    }
    return true;
  }

  private static void executeFileQuery(Config config, CompileChain compileChain, QueryContext ctx) throws IOException {
    String query = readFile(config.getValue("-qf"));
    executeQuery(config, compileChain, ctx, query);
  }

  private static void executeQuery(Config config, CompileChain compileChain, QueryContext ctx, String query) {
    if (query == null || query.trim().isEmpty()) {
      System.err.println("Error: Query cannot be empty.");
      return;
    }

    Query xq = new Query(compileChain, query);

    if (config.isSet("-p")) {
      xq.prettyPrint();
    }

    try {
      config.output.result(xq, ctx, query);
    } catch (final IOException exception) {
      throw new UncheckedIOException(exception);
    }
    if (config.prompt != null)
      config.prompt.observe(query, ctx);
  }

  private static void executeInteractiveQuery(Config config, CompileChain compileChain, SirixQueryContext ctx)
      throws IOException {
    final boolean ownTerminal = config.terminal == null;
    try (Terminal terminal = ownTerminal
        ? TerminalBuilder.builder().system(true).build()
        : null) {
      config.prompt = new ShellPrompt();
      final ShellHighlighter highlighter = new ShellHighlighter(config.palette);
      LineReader lineReader = LineReaderBuilder.builder()
                                               .terminal(ownTerminal
                                                   ? terminal
                                                   : config.terminal)
                                               .highlighter(highlighter)
                                               .variable(LineReader.SECONDARY_PROMPT_PATTERN, "%M%P > ")
                                               .variable(LineReader.INDENTATION, 2)
                                               .variable(LineReader.LIST_MAX, 100)
                                               .variable(LineReader.HISTORY_FILE, LOCATION.resolve("history"))
                                               .build();

      while (true) {
        System.out.println("Enter query string (terminate with Control-D):");
        String query = readStringFromScannerWithEndMark(lineReader,
            config.palette.orange() + config.prompt.text() + config.palette.reset(), highlighter);
        if (query == null)
          break;

        executeInteractively(config, compileChain, ctx, query);
      }
    }
  }

  /**
   * Runs a query script from the {@code -iqf} file, or stdin for {@code -}. Queries are separated by
   * empty or space/tab-only lines and run in order in one session; a failing query is reported and
   * the script continues.
   *
   * @return true if every query succeeded
   */
  private static boolean executeQueryScript(Config config, CompileChain compileChain, SirixQueryContext ctx)
      throws IOException {
    final String file = config.getValue("-iqf");
    final String script = "-".equals(file)
        ? readString()
        : readFile(file);
    boolean succeeded = true;
    final StringBuilder query = new StringBuilder();
    for (final String line : script.split("\\r?\\n", -1)) {
      if (!line.matches("[ \\t]*")) {
        if (!query.isEmpty())
          query.append('\n');
        query.append(line);
      } else if (!query.isEmpty()) {
        succeeded &= executeInteractively(config, compileChain, ctx, query.toString());
        query.setLength(0);
      }
    }
    if (!query.isEmpty())
      succeeded &= executeInteractively(config, compileChain, ctx, query.toString());
    return succeeded;
  }

  /**
   * Runs one query of an interactive session. Whatever runtime failure the query raises while it is
   * compiled, evaluated, applied or serialized ends only that query: it is reported with an error
   * code and the session continues with the next query, which finds neither pending updates nor open
   * read transactions of the failed one (QRY-802). A read of the query that does not end is named and
   * keeps its transactions until it does (QRY-806). Errors are not caught.
   *
   * @return true if the query succeeded
   */
  private static boolean executeInteractively(Config config, CompileChain compileChain, SirixQueryContext ctx,
      String query) {
    ctx.forgetDateTime();
    final ReadTransactionScope readers = new ReadTransactionScope(TASK_WAIT);
    try {
      readers.run(() -> executeQuery(config, compileChain, ctx, query));
      if (!readers.awaitTasks(0).isEmpty())
        config.withRunningReads.add(readers);
      return true;
    } catch (final RuntimeException failure) {
      // The session reuses one context: a failed query's pending updates must never be applied
      // by a later query.
      ctx.setUpdateList(null);
      final List<String> stillRunning = readers.release(failure);
      handleQueryException(config, asQueryException(failure));
      if (!stillRunning.isEmpty()) {
        config.output.stillRunning(stillRunning);
        config.withRunningReads.add(readers);
      }
      return false;
    }
  }

  /** A non-query failure is reported under Brackit's internal dynamic error code. */
  static QueryException asQueryException(final RuntimeException failure) {
    // spec: TXN-705 -- under whatever wrapper it arrives, an unknown commit outcome is reported in
    // its own words: the user must not read it as a failed query to run again.
    final String message = failure.getMessage();
    final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
    if (unknown != null)
      return new QueryException(failure, ErrorCode.BIT_DYN_INT_ERROR, "%s", unknown.getMessage());
    if (failure instanceof QueryException queryException)
      return queryException;
    return new QueryException(failure, ErrorCode.BIT_DYN_INT_ERROR, "%s", message == null || message.isBlank()
        ? failure.getClass().getName()
        : message.strip());
  }

  private static void handleQueryException(Config config, QueryException e) {
    config.output.error(e);
    if (config.isSet("-d")) {
      logger.error("Query execution failed", e);
    }
  }

  private static void handleException(Exception e) {
    if (e instanceof IOException) {
      System.err.println("I/O Error: " + e.getMessage());
    } else {
      System.err.println("Error: " + e.getMessage());
    }
  }

  static String readStringFromScannerWithEndMark(LineReader lineReader, String prompt, ShellHighlighter highlighter) {
    StringBuilder strbuf = new StringBuilder();

    while (true) {
      final String line;
      try {
        highlighter.prefix(strbuf.isEmpty()
            ? ""
            : strbuf.toString() + System.lineSeparator());
        line = lineReader.readLine(strbuf.isEmpty()
            ? prompt
            : "");
      } catch (EndOfFileException e) {
        // Control-D: run what has been entered so far, or exit the shell if nothing has.
        break;
      } catch (UserInterruptException e) {
        // Control-C: exit the shell.
        return null;
      }
      if (line == null)
        break;
      if (line.isEmpty()) {
        if (strbuf.isEmpty())
          continue;
        break;
      }
      if (!strbuf.isEmpty())
        strbuf.append(System.lineSeparator());
      strbuf.append(line);
    }

    return strbuf.isEmpty()
        ? null
        : strbuf.toString();
  }


  private static String readString() throws IOException {
    int r;
    ByteArrayOutputStream payload = new ByteArrayOutputStream();

    while ((r = System.in.read()) != -1) {
      payload.write(r);
    }

    return payload.toString(StandardCharsets.UTF_8);
  }

  private static Config parseParams(String[] args) throws Exception {
    Config config = new Config();

    for (int i = 0; i < args.length; i++) {
      String s = args[i];
      Option option = findOption(s);
      if (option != null) {
        if (option.hasValue && i + 1 == args.length)
          throw new IllegalArgumentException("Missing value of parameter: " + s);
        String val = option.hasValue
            ? args[++i]
            : null;
        config.setOption(option.key, val);
      } else {
        printUsage();
        throw new Exception("Invalid parameter: " + s);
      }
    }

    return config;
  }

  private static Option findOption(String key) {
    return options.stream().filter(o -> o.key.equals(key)).findFirst().orElse(null);
  }

  private static String readFile(String file) throws IOException {
    return Files.readString(Path.of(file));
  }

  private static void printUsage() {
    System.out.printf("Usage: java %s [options]%n", Main.class.getName());
    System.out.println("Options:");

    for (Option o : options) {
      System.out.print(" ");
      System.out.print(o.key);
      if (o.hasValue) {
        System.out.print(" <param>\t");
      } else {
        System.out.print("\t\t");
      }
      System.out.print("- ");
      System.out.println(o.desc);
    }
  }

  private static List<Option> initializeOptions() {
    List<Option> opts = new ArrayList<>();
    opts.add(new Option("-qf", "query file [use '-' for stdin (default)]", true));
    opts.add(new Option("-q", "query string", true));
    opts.add(new Option("-iqf", "query script, queries separated by blank lines [use '-' for stdin]", true));
    opts.add(new Option("-iq", "query strings", false));
    opts.add(new Option("-fType", "default document type [xml (default) or json]", true));
    opts.add(new Option("-f", "default document [path or URI]", true));
    opts.add(new Option(IGNORE_EXTERNAL_DEFINITIONS,
        "load the default XML document without the definitions it names outside itself", false));
    opts.add(new Option("--no-color", "disable terminal colours and presentation", false));
    opts.add(new Option("-p", "pretty print", false));
    opts.add(new Option("-d", "debug", false));
    return opts;
  }

  /** Closes the stores at the end of the session, but not under a read that still runs (QRY-806). */
  private record Stores(Config config, BasicXmlDBStore xml, BasicJsonDBStore json) implements AutoCloseable {
    @Override
    public void close() {
      final long started = System.nanoTime();
      final List<String> stillRunning = new ArrayList<>(0);
      for (final ReadTransactionScope query : config.withRunningReads) {
        stillRunning.addAll(query.awaitTasks(TASK_WAIT.toNanos() - (System.nanoTime() - started)));
      }
      config.output.stillRunning(stillRunning);
      config.readsOutlastedSession = !stillRunning.isEmpty();
      if (stillRunning.isEmpty()) {
        try (xml; json) {
          logger.debug("Closing the stores.");
        }
      }
    }
  }

  private static class Config {
    final Map<String, String> options = new HashMap<>();
    Terminal terminal;
    ShellPalette palette = ShellPalette.NONE;
    ShellPrompt prompt;
    /** The queries of an interactive session that had ended while one of their reads still ran. */
    final List<ReadTransactionScope> withRunningReads = new ArrayList<>(0);
    boolean readsOutlastedSession;
    ShellOutput output = new ShellOutput(ShellPalette.NONE, outputWriter(System.out), outputWriter(System.err));

    boolean isSet(String option) {
      return options.containsKey(option);
    }

    String getValue(String option) {
      return options.get(option);
    }

    void setOption(String option, String value) {
      options.put(option, value);
    }
  }

  private static class Option {
    final String key;
    final String desc;
    final boolean hasValue;

    Option(String key, String desc, boolean hasValue) {
      this.key = key;
      this.desc = desc;
      this.hasValue = hasValue;
    }
  }
}
