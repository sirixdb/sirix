package io.sirix.query.function;

import io.brackit.query.compiler.BaseResolver;
import io.sirix.access.ResourceAccessScope;
import java.io.IOException;

/**
 * Asks the request's policy before a query's {@code import module ... at} opens the location it
 * names (REST-226). A location is a file or URL of the server, and the import opens it while the
 * query is compiled, before any function runs. Modules registered with the resolver need no
 * location and are not asked about.
 */
public final class ServerFileModuleResolver extends BaseResolver {

  @Override
  protected String load(final String location) throws IOException {
    ResourceAccessScope.checkServerFile();
    return super.load(location);
  }
}
