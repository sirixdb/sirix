package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.xml.XmlResourceSession
import io.sirix.io.StorageType
import io.sirix.rest.RouteProbe
import io.sirix.service.xml.shredder.XmlShredder
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.Example
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.Tuple
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import org.w3c.dom.Element
import org.w3c.dom.Node
import org.xml.sax.InputSource
import java.io.StringReader
import java.nio.file.Files
import java.nio.file.Path
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory

private const val REST_URI = "https://sirix.io/rest"

/**
 * REST-203 / REST-222 over small random XML documents: a read of an XML resource answers 200 with
 * well-formed XML that holds exactly the stored document cut at `maxLevel`, whatever the metadata
 * mode, the JSON-only `maxChildren` and any `Accept` that admits XML.
 *
 * The expected tree comes from the JDK's parser and the depth of each element alone, so it shares
 * no code with the serializer.
 */
@Tag("offline")
class XmlLimitedReadProperty {

    data class Read(val metaData: String?, val maxLevel: Int?, val maxChildren: Int?, val accept: String?) {
        fun query(): String = listOfNotNull(
            metaData?.let { "withMetaData=$it" }, maxLevel?.let { "maxLevel=$it" }, maxChildren?.let { "maxChildren=$it" }
        ).joinToString("&", prefix = "?")
    }

    @Property(tries = 200)
    fun aLimitedReadIsTheStoredDocumentCutAtMaxLevel(
        @ForAll("documents") document: String, @ForAll("reads") read: Read
    ) {
        store(document)
        val (status, type, body) = runBlocking {
            val (client, port) = endpoint.await()
            val request = client.get(port, "127.0.0.1", "/db/res" + read.query())
            read.accept?.let { request.putHeader("accept", it) }
            val response = request.send().coAwait()
            Triple(response.statusCode(), response.getHeader("Content-Type"), response.bodyAsString())
        }
        assertEquals(200, status, body)
        assertEquals("application/xml", type)
        val items = parse(body!!).getElementsByTagNameNS(REST_URI, "item")
        assertEquals(1, items.length, body)
        val full = read.metaData == "true" || read.metaData == "all"
        assertEquals(
            listOf(expected(parse(document), 0, read.maxLevel ?: Int.MAX_VALUE, full)), children(items.item(0)), body
        )
    }

    /** Commits [document] as the next revision of the one resource, so a try writes no file. */
    private fun store(document: String) {
        database.beginResourceSession("res").use { session ->
            session.beginNodeTrx().use { writer ->
                if (writer.moveToDocumentRoot() && writer.moveToFirstChild()) writer.remove()
                writer.moveToDocumentRoot()
                writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document))
            }
        }
    }

    @Example
    fun aFreshContainerServesRequests() = runBlocking {
        val (client, port) = endpoint.await()
        val response = client.get(port, RouteProbe.HOST, "/health").timeout(RouteProbe.LIMIT_MS).send().coAwait()
        assertEquals(200, response.statusCode())
    }

    @Provide
    fun reads(): Arbitrary<Read> = Combinators.combine(
        Arbitraries.of("nodeKey", "nodeKeyAndChildCount", "true", "all", "false").injectNull(0.2),
        Arbitraries.integers().between(1, 6).injectNull(0.2),
        Arbitraries.integers().between(1, 50).injectNull(0.5),
        Arbitraries.of("*/*", "application/xml", "application/json, text/plain, */*").injectNull(0.2)
    ).`as`(::Read)

    @Provide
    fun documents(): Arbitrary<String> = element(4)

    private fun element(depth: Int): Arbitrary<String> {
        val leaves = Arbitraries.of("text", "a &amp; b", "&lt;é&gt;", "<!--note-->", "<?target data?>")
        val child = if (depth == 0) leaves else Arbitraries.frequencyOf(
            Tuple.of(1, leaves),
            Tuple.of(2, Arbitraries.lazy { element(depth - 1) })
        )
        return Combinators.combine(
            Arbitraries.of("a", "b", "p:c"),
            Arbitraries.of("", " x=\"1\"", " x=\"&quot;&amp;\" y=\"\"", " p:x=\"1\""),
            child.list().ofMaxSize(3)
        ).`as` { name, attributes, content ->
            // Adjacent texts are one node after parsing, so keep them apart.
            val children = content.filterIndexed { index, node -> index == 0 || isMarkup(node) || isMarkup(content[index - 1]) }
            "<$name xmlns:p=\"urn:p\"$attributes>${children.joinToString("")}</$name>"
        }
    }

    private fun isMarkup(node: String) = node.startsWith("<")

    private fun expected(node: Node, level: Int, maxLevel: Int, full: Boolean): Any {
        if (node !is Element) return leaf(node)
        val children = if (level + 1 < maxLevel) {
            (0 until node.childNodes.length).map { expected(node.childNodes.item(it), level + 1, maxLevel, full) }
        } else {
            emptyList()
        }
        val metaData = if (full) setOf("id", "lastModifiedRevision", "previousRevision") else setOf("id")
        return listOf(node.nodeName, attributes(node), metaData, children)
    }

    private fun children(node: Node): List<Any> = (0 until node.childNodes.length).map { node.childNodes.item(it) }
        .filter { it.nodeType != Node.TEXT_NODE || it.nodeValue.isNotBlank() }
        .map { child ->
            if (child is Element) {
                val metaData = (0 until child.attributes.length).map { child.attributes.item(it) }
                    .filter { it.namespaceURI == REST_URI }.map { it.localName }.toSet()
                listOf(child.nodeName, attributes(child), metaData, children(child))
            } else {
                leaf(child)
            }
        }

    // Pretty printing indents text that has siblings; the generated texts carry no outer whitespace.
    private fun leaf(node: Node): Any = Triple(node.nodeType, node.nodeName, node.nodeValue.trim())

    private fun attributes(element: Element): Map<String, String> =
        (0 until element.attributes.length).map { element.attributes.item(it) }
            .filter { it.namespaceURI != XMLConstants.XMLNS_ATTRIBUTE_NS_URI && it.namespaceURI != REST_URI }
            .associate { "{${it.namespaceURI}}${it.localName}" to it.nodeValue }

    private fun parse(xml: String): Element {
        val factory = DocumentBuilderFactory.newInstance()
        factory.isNamespaceAware = true
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        return factory.newDocumentBuilder().parse(InputSource(StringReader(xml))).documentElement
    }

    private companion object {
        lateinit var endpoint: CompletableDeferred<Pair<WebClient, Int>>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: Path
        lateinit var server: Deferred<Unit>

        /** Open for all tries: an in-memory resource lives as long as its database is open. */
        lateinit var database: Database<XmlResourceSession>

        /** One server for all tries: [OfflineRestServer] stops it when its block returns. */
        @JvmStatic
        @BeforeContainer
        fun startServer() {
            endpoint = CompletableDeferred()
            finished = CompletableDeferred()
            directory = Files.createTempDirectory("xml-limited-read")
            val path = DescendantCountRestSupport.database(directory, "db")
            Databases.createXmlDatabase(DatabaseConfiguration(path))
            database = Databases.openXmlDatabase(path)
            database.createResource(ResourceConfiguration.newBuilder("res").storageType(StorageType.IN_MEMORY).build())
            server = CoroutineScope(Dispatchers.IO).async {
                OfflineRestServer.withHttp(directory) { client, port ->
                    endpoint.complete(client to port)
                    finished.await()
                }
            }
            server.invokeOnCompletion { failure -> failure?.let(endpoint::completeExceptionally) }
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            finished.complete(Unit)
            runBlocking { server.await() }
            database.close()
            directory.toFile().deleteRecursively()
        }
    }
}
