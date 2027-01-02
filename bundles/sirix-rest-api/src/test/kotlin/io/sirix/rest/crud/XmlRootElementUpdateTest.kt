package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.api.xml.XmlNodeReadOnlyTrx
import io.sirix.node.NodeKind
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.nio.file.Path

/**
 * JAPI-304 and REST-223 through the update request: an element is inserted into a document without a
 * root element, and the root element is replaced while comments and instructions stand beside it,
 * which stay the same nodes.
 */
@Tag("offline")
@Timeout(120)
class XmlRootElementUpdateTest {
    @TempDir
    lateinit var directory: Path

    /** The document holds the comment 1 and the instruction 3; its root element 2 was deleted. */
    @ParameterizedTest
    @CsvSource(
        delimiter = '|',
        value = [
            "nodeId=1&insert=asLeftSibling|<s> <!--c-->1 <?p x?>3",
            "nodeId=1&insert=asRightSibling|<!--c-->1 <s> <?p x?>3",
            "nodeId=3&insert=asLeftSibling|<!--c-->1 <s> <?p x?>3",
            "nodeId=3&insert=asRightSibling|<!--c-->1 <?p x?>3 <s>"
        ]
    )
    @Verifies("JAPI-304")
    fun anElementIsInsertedIntoADocumentWithoutARootElement(request: String, expected: String) =
        update("<!--c--><r/><?p x?>", true, request, expected)

    @ParameterizedTest
    @CsvSource(
        delimiter = '|',
        value = [
            "<!--c--><r/>|nodeId=2&insert=replace|<!--c-->1 <s>",
            "<r/><?p x?>|nodeId=1&insert=replace|<s> <?p x?>2",
            "<!--c--><r/><?p x?>|nodeId=2&insert=replace|<!--c-->1 <s> <?p x?>3",
            "<!--c--><r/><?p x?>|nodeId=2|<!--c-->1 <s> <?p x?>3"
        ]
    )
    @Verifies("JAPI-304")
    fun theRootElementIsReplacedBesideOtherNodes(document: String, request: String, expected: String) =
        update(document, false, request, expected)

    /** A request that names no node, or the document node, acts on the root element. */
    @ParameterizedTest
    @CsvSource(
        delimiter = '|',
        value = [
            "insert=replace|<!--c-->1 <s> <?p x?>3",
            "nodeId=0&insert=replace|<!--c-->1 <s> <?p x?>3",
            "a=b|<!--c-->1 <s> <?p x?>3",
            "insert=asFirstChild|<!--c-->1 <r>2 <?p x?>3"
        ]
    )
    @Verifies("REST-223")
    fun aRequestWithoutANodeActsOnTheRootElement(request: String, expected: String) =
        update("<!--c--><r/><?p x?>", false, request, expected)

    /** A document without a root element offers its first node, and an empty one itself. */
    @ParameterizedTest
    @CsvSource(
        delimiter = '|',
        value = [
            "<!--c--><r/><?p x?>|insert=asRightSibling|<!--c-->1 <s> <?p x?>3",
            "<r/>|insert=asFirstChild|<s>"
        ]
    )
    @Verifies("REST-223")
    fun aRequestWithoutANodeFindsAPlaceWithoutARootElement(document: String, request: String, expected: String) =
        update(document, true, request, expected)

    /** The expected text lists the nodes of the document; a node that was there has its key behind it. */
    private fun update(document: String, withoutRoot: Boolean, request: String, expected: String): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "application/xml")
                .sendBuffer(Buffer.buffer(document)).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            if (withoutRoot) {
                val root = if (document.startsWith("<!--")) 2 else 1
                val deleted = client.delete(port, "127.0.0.1", "/db/res?nodeId=$root")
                    .putHeader("Content-Type", "application/xml").send().coAwait()
                assertEquals(true, deleted.statusCode() in 200..204, deleted.bodyAsString())
            }
            val response = client.post(port, "127.0.0.1", "/db/res?$request")
                .putHeader("Content-Type", "application/xml").sendBuffer(Buffer.buffer("<s/>")).coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
        }
        Databases.openXmlDatabase(directory.resolve("sirix-data").resolve("db")).use { database ->
            database.beginResourceSession("res").use { session ->
                assertEquals(if (withoutRoot) 3 else 2, session.mostRecentRevisionNumber)
                val before = session.beginNodeReadOnlyTrx(1).use { nodes(it).map { (_, key) -> key } }
                val after = session.beginNodeReadOnlyTrx().use(::nodes)
                assertEquals(expected, after.joinToString(" ") { (text, key) -> if (key in before) text + key else text })
            }
        }
    }

    private fun nodes(rtx: XmlNodeReadOnlyTrx): List<Pair<String, Long>> {
        val nodes = ArrayList<Pair<String, Long>>()
        rtx.moveToDocumentRoot()
        var child = rtx.moveToFirstChild()
        while (child) {
            val text = when (rtx.kind) {
                NodeKind.COMMENT -> "<!--${rtx.value}-->"
                NodeKind.PROCESSING_INSTRUCTION -> "<?${rtx.name.localName} ${rtx.value}?>"
                else -> "<${rtx.name.localName}>"
            }
            nodes.add(text to rtx.nodeKey)
            child = rtx.moveToRightSibling()
        }
        return nodes
    }
}
