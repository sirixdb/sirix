package io.sirix.query.function.xml.io;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.module.StaticContext;
import io.sirix.access.MutationGate;
import io.sirix.diff.service.FMSEImport;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.function.ImportInput;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.node.XmlStoreOptions;
import io.sirix.service.xml.shredder.XmlShredder;
import java.io.IOException;
import java.nio.file.Path;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import org.jspecify.annotations.Nullable;

/** Imports inline XML as one FMSE revision; embedded callers may also supply a local file path. */
public final class Import extends AbstractFunction {
  public static final QNm IMPORT = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "import");

  public Import(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  private static boolean dropsWhitespaceOnlyText(final @Nullable Sequence options) {
    if (options == null) {
      return false;
    }
    if (options instanceof Object object) {
      return XmlStoreOptions.ofImport(object, "xn:import").dropWhitespaceOnlyText();
    }
    throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
        "The fourth argument of xn:import is the options object");
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    final boolean dropWhitespaceOnlyText = args.length >= 4 && dropsWhitespaceOnlyText(args[3]);
    final String databaseName = ((Str) args[0]).stringValue();
    final String resourceName = ((Str) args[1]).stringValue();
    final XmlDBStore store = (XmlDBStore) ctx.getNodeStore();
    final XmlDBCollection initial = store.lookup(databaseName);
    if (initial == null) {
      throw new QueryException(new QNm("Database does not exist"));
    }
    final Path databasePath = initial.getDatabase().getDatabaseConfig().getDatabaseFile();
    try (var gate = MutationGate.acquireResource(databasePath, resourceName)) {
      final XmlDBCollection collection = store.lookup(databaseName);
      if (collection == null) {
        throw new QueryException(new QNm("Database does not exist"));
      }
      if (!collection.getDatabase().existsResource(resourceName)) {
        throw new QueryException(new QNm("ResourceNotFound"), "Resource '%s' does not exist", resourceName);
      }
      final var targetSession = collection.getDatabase().beginResourceSession(resourceName);
      MutationAuthorization.requireWritable(ctx, collection.getName(), targetSession.getResourceConfig().getName());
      final String source = ((Str) args[2]).stringValue();
      final boolean fileSource = !(store instanceof ContentOnlyStore) && !source.stripLeading().startsWith("<");
      if (!fileSource) {
        ImportInput.validateXml(source);
      }
      final FMSEImport fmse = new FMSEImport();
      if (fileSource) {
        fmse.importNewVersion(targetSession, Path.of(source), null, dropWhitespaceOnlyText);
      } else {
        final XMLEventReader input = XmlShredder.createStringReader(source);
        try {
          fmse.importNewVersion(targetSession, dropWhitespaceOnlyText
              ? XmlShredder.dropWhitespaceOnlyText(input)
              : input, null);
        } finally {
          input.close();
        }
      }
      return collection.getDocument(resourceName);
    } catch (final IOException | XMLStreamException failure) {
      throw new QueryException(failure, new QNm("XML import failed"));
    }
  }
}
