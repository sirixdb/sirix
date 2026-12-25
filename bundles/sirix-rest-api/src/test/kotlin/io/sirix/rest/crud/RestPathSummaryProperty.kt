package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.io.StorageType
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.array
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.assertClasses
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.key
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.read
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.xmlStep
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.spec.Verifies
import io.vertx.core.json.Json
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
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
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.constraints.IntRange
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.w3c.dom.Element
import org.w3c.dom.Node
import org.w3c.dom.ProcessingInstruction
import org.xml.sax.InputSource
import java.io.StringReader
import java.nio.file.Files
import java.nio.file.Path
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory

/** The occurrences of each path class of a document. */
private typealias Classes = MutableMap<List<JsonObject>, Int>

/**
 * REST-501 and REST-502 over a growing history of small random documents: the rows of any revision
 * are exactly the path classes of the document that revision holds, each with its number of
 * occurrences, in an order that lists every parent first.
 *
 * The expected classes come from the document text alone, through Jackson and the JDK's XML parser,
 * so they share no code with the path summary.
 */
@Verifies("REST-501")
@Verifies("REST-502")
@Tag("offline")
class RestPathSummaryProperty {
    @Property(tries = 150)
    fun jsonRowsAreTheClassesOfTheRevisionsDocument(
        @ForAll("jsonDocuments") document: String, @ForAll @IntRange(max = 1_000_000) earlier: Int
    ) {
        json.beginResourceSession("res").use { session ->
            session.beginNodeTrx().use { writer ->
                writer.moveToDocumentRoot()
                if (writer.moveToFirstChild()) writer.remove()
                writer.moveToDocumentRoot()
                writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO)
                writer.commit()
            }
        }
        jsonHistory.add(HashMap<List<JsonObject>, Int>().also { classesOf(Json.decodeValue(document), emptyList(), it) })
        assertRevisions("json", jsonHistory, earlier)
    }

    @Property(tries = 150)
    fun xmlRowsAreTheClassesOfTheRevisionsDocument(
        @ForAll("xmlDocuments") document: String, @ForAll @IntRange(max = 1_000_000) earlier: Int
    ) {
        xml.beginResourceSession("res").use { session ->
            session.beginNodeTrx().use { writer ->
                writer.moveToDocumentRoot()
                if (writer.moveToFirstChild()) writer.remove()
                writer.moveToDocumentRoot()
                writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No)
                writer.commit()
            }
        }
        val root = parser.newDocumentBuilder().parse(InputSource(StringReader(document))).documentElement
        xmlHistory.add(HashMap<List<JsonObject>, Int>().also { classesOf(root, emptyList(), it) })
        assertRevisions("xml", xmlHistory, earlier)
    }

    private fun assertRevisions(db: String, history: List<Map<List<JsonObject>, Int>>, earlier: Int) = runBlocking {
        val (client, port) = endpoint.await()
        val head = history.lastIndex
        assertClasses(read(client.get(port, "127.0.0.1", "/$db/res/pathSummary").send().coAwait(), head), history[head])
        val revision = earlier % history.size
        val old = client.get(port, "127.0.0.1", "/$db/res/pathSummary?revision=$revision").send().coAwait()
        assertClasses(read(old, revision), history[revision])
    }

    private fun classesOf(value: Any?, path: List<JsonObject>, classes: Classes) {
        when (value) {
            is JsonObject -> for (name in value.fieldNames()) {
                val member = path.plusElement(key(name))
                classes.merge(member, 1, Int::plus)
                classesOf(value.getValue(name), member, classes)
            }
            is JsonArray -> {
                val elements = path.plusElement(array())
                classes.merge(elements, 1, Int::plus)
                for (element in value) classesOf(element, elements, classes)
            }
        }
    }

    private fun classesOf(node: Node, path: List<JsonObject>, classes: Classes) {
        if (node is ProcessingInstruction) {
            classes.merge(path.plusElement(JsonObject().put("kind", "processingInstruction").put("name", node.target)), 1, Int::plus)
        }
        if (node !is Element) return
        val element = path.plusElement(xmlStep("element", node.localName, node.namespaceURI.orEmpty()))
        classes.merge(element, 1, Int::plus)
        for (index in 0 until node.attributes.length) {
            val attribute = node.attributes.item(index)
            val step = if (attribute.namespaceURI == XMLConstants.XMLNS_ATTRIBUTE_NS_URI) {
                xmlStep("namespace", if (attribute.prefix == null) "" else attribute.localName, attribute.nodeValue)
            } else {
                xmlStep("attribute", attribute.localName, attribute.namespaceURI.orEmpty())
            }
            classes.merge(element.plusElement(step), 1, Int::plus)
        }
        for (index in 0 until node.childNodes.length) classesOf(node.childNodes.item(index), element, classes)
    }

    @Provide
    fun jsonDocuments(): Arbitrary<String> = container(4).map(Json::encode)

    private fun container(depth: Int): Arbitrary<Any> {
        val scalars: Arbitrary<Any> = Arbitraries.of(0, -2.5, true, "text")
        val value = if (depth == 0) scalars else Arbitraries.oneOf(scalars, Arbitraries.lazy { container(depth - 1) })
        val names = Arbitraries.oneOf(
            Arbitraries.of("a", "b", "a/b", "[]", "__array__", "", "0", "a:b", "é", "e\u0301", "\"\\\n"),
            Arbitraries.strings().withCharRange('\u0000', '\u00ff').ofMaxLength(3)
        )
        return Arbitraries.oneOf(
            value.list().ofMaxSize(3).map { JsonArray(it) },
            Arbitraries.maps(names, value).ofMaxSize(4).map { JsonObject(it) }
        )
    }

    @Provide
    fun xmlDocuments(): Arbitrary<String> = element(4)

    private fun element(depth: Int): Arbitrary<String> {
        val leaves = Arbitraries.of("text", "<!--note-->", "<?first data?>", "<?second data?>")
        val child = if (depth == 0) leaves else Arbitraries.oneOf(leaves, Arbitraries.lazy { element(depth - 1) })
        return Combinators.combine(
            // p and q are two prefixes of one namespace: the element classes of both are the same.
            Arbitraries.of("a", "b", "p:a", "q:a"),
            Arbitraries.of("", " xmlns='urn:default'", " xmlns:r='urn:p'", " xmlns:r='urn:&quot;r&amp;'"),
            Arbitraries.of("", " x='1'", " p:x='1'", " x='1' p:x='2' y=''"),
            child.list().ofMaxSize(3)
        ).`as` { name, declaration, attributes, children ->
            "<$name xmlns:p='urn:p' xmlns:q='urn:p'$declaration$attributes>${children.joinToString("")}</$name>"
        }
    }

    private companion object {
        val parser: DocumentBuilderFactory = DocumentBuilderFactory.newInstance().apply { isNamespaceAware = true }
        // Set in start(): one JVM can run this class more than once, as the mutation lane does.
        lateinit var endpoint: CompletableDeferred<Pair<WebClient, Int>>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: Path
        lateinit var server: Deferred<Unit>
        lateinit var json: Database<JsonResourceSession>
        lateinit var xml: Database<XmlResourceSession>

        /** The expected classes per revision; bootstrap has none. */
        lateinit var jsonHistory: MutableList<Map<List<JsonObject>, Int>>
        lateinit var xmlHistory: MutableList<Map<List<JsonObject>, Int>>

        /** One server and one resource per format for all tries, so the history grows. */
        @JvmStatic
        @BeforeContainer
        fun start() {
            endpoint = CompletableDeferred()
            finished = CompletableDeferred()
            jsonHistory = mutableListOf(emptyMap())
            xmlHistory = mutableListOf(emptyMap())
            directory = Files.createTempDirectory("path-summary")
            val jsonPath = DescendantCountRestSupport.database(directory, "json")
            val xmlPath = DescendantCountRestSupport.database(directory, "xml")
            check(Databases.createJsonDatabase(DatabaseConfiguration(jsonPath)))
            check(Databases.createXmlDatabase(DatabaseConfiguration(xmlPath)))
            json = Databases.openJsonDatabase(jsonPath)
            xml = Databases.openXmlDatabase(xmlPath)
            for (database in listOf(json, xml)) {
                check(database.createResource(
                    ResourceConfiguration.newBuilder("res").storageType(StorageType.FILE_CHANNEL).build()
                ))
            }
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
        fun stop() {
            finished.complete(Unit)
            runBlocking { server.await() }
            json.close()
            xml.close()
            directory.toFile().deleteRecursively()
        }
    }
}
