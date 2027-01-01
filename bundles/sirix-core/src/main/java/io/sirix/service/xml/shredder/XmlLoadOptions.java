package io.sirix.service.xml.shredder;

/**
 * What a caller chooses for the load of an XML document. The names of the components are the names
 * of the options in the option objects of queries, over REST and in the MCP server.
 *
 * @param dropWhitespaceOnlyText whether texts of white space only, such as the indentation between
 *        elements, are left out (JAPI-318); they are kept otherwise
 * @param ignoreExternalDefinitions whether a document is loaded without the definitions it names
 *        outside itself, its external subset and external parameter entities (JAPI-320). Nothing
 *        outside the document is read either way: without the option such a document is refused
 */
public record XmlLoadOptions(boolean dropWhitespaceOnlyText, boolean ignoreExternalDefinitions) {

  /** Every text is kept, and a document that needs external definitions is refused. */
  public static final XmlLoadOptions DEFAULT = new XmlLoadOptions(false, false);

  /** The name of the option that leaves texts of white space only out. */
  public static final String DROP_WHITESPACE_ONLY_TEXT = "dropWhitespaceOnlyText";

  /** The name of the option that loads a document without its external definitions. */
  public static final String IGNORE_EXTERNAL_DEFINITIONS = "ignoreExternalDefinitions";

  /**
   * These options with another choice about texts of white space only.
   *
   * @param drop whether they are left out
   * @return the options
   */
  public XmlLoadOptions withDropWhitespaceOnlyText(final boolean drop) {
    return new XmlLoadOptions(drop, ignoreExternalDefinitions);
  }

  /**
   * These options with another choice about external definitions.
   *
   * @param ignore whether documents are loaded without them
   * @return the options
   */
  public XmlLoadOptions withIgnoreExternalDefinitions(final boolean ignore) {
    return new XmlLoadOptions(dropWhitespaceOnlyText, ignore);
  }
}
