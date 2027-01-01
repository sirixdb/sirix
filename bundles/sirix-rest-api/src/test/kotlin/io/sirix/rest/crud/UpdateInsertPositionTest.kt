package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

/**
 * REST-228: every insert position at every kind of node. What a valid combination gives follows from the text of
 * the document; every other one is a 400 with a reason that leaves the resource and the next writer alone.
 */
@Tag("offline")
@Timeout(240)
@Verifies("REST-228")
class UpdateInsertPositionTest {
    @TempDir
    lateinit var directory: Path

    /** What a node is where a body is inserted, by the table of REST-228. */
    private enum class Place { DOCUMENT, ROOT, ELEMENT, TOP_LEVEL, LEAF, NO_TREE_NODE }

    /** A node by its key, and its text in the document. */
    private class XmlTarget(val key: Int, val place: Place, val text: String)

    private val xmlDocument = "<!--c--><?p x?><r xmlns:n=\"u\" a=\"1\">t<!--d--><?q y?><e/></r><!--z-->"
    private val xmlRoot = "<r xmlns:n=\"u\" a=\"1\">t<!--d--><?q y?><e/></r>"
    private val xmlTargets = listOf(
        XmlTarget(0, Place.DOCUMENT, xmlRoot), XmlTarget(1, Place.TOP_LEVEL, "<!--c-->"),
        XmlTarget(2, Place.TOP_LEVEL, "<?p x?>"), XmlTarget(3, Place.ROOT, xmlRoot),
        XmlTarget(4, Place.NO_TREE_NODE, "xmlns:n=\"u\""), XmlTarget(5, Place.NO_TREE_NODE, "a=\"1\""),
        XmlTarget(6, Place.LEAF, "t"), XmlTarget(7, Place.LEAF, "<!--d-->"), XmlTarget(8, Place.LEAF, "<?q y?>"),
        XmlTarget(9, Place.ELEMENT, "<e/>"), XmlTarget(10, Place.TOP_LEVEL, "<!--z-->")
    )

    @ParameterizedTest
    @ValueSource(strings = ["asFirstChild", "asLeftSibling", "asRightSibling", "replace"])
    fun anXmlBodyIsInsertedWhereItCanStand(insert: String) = withServer { client, port ->
        for (target in xmlTargets) {
            // The address 0 stands for the root element (REST-223).
            val root = target.place == Place.ROOT || target.place == Place.DOCUMENT
            val element = root || target.place == Place.ELEMENT
            val inTheTree = element || target.place == Place.LEAF
            val expected = when (insert) {
                "asFirstChild" -> if (!element) null else if (root) xmlDocument.replace("a=\"1\">", "a=\"1\"><s/>")
                    else xmlDocument.replace("<e/>", "<e><s/></e>")
                "replace" -> if (inTheTree) xmlDocument.replaceText(target.text, "<s/>") else null
                "asLeftSibling" -> if (inTheTree && !root) xmlDocument.replaceText(target.text, "<s/>${target.text}") else null
                else -> if (inTheTree && !root) xmlDocument.replaceText(target.text, "${target.text}<s/>") else null
            }
            check(client, port, "xml", xmlDocument, target.key, insert, "<s/>", expected)
        }
    }

    /** The text t of the document is found behind the start tag only. */
    private fun String.replaceText(text: String, by: String) =
        if (text == "t") replace("a=\"1\">t", "a=\"1\">$by") else replace(text, by)

    /** Beside a comment and an instruction an element can stand, or replace them, while there is no root element. */
    @ParameterizedTest
    @ValueSource(strings = ["asFirstChild", "asLeftSibling", "asRightSibling", "replace"])
    fun aDocumentWithoutARootElementTakesOne(insert: String) = withServer { client, port ->
        val rest = "<!--c--><?p x?>"
        for ((key, text) in listOf(1 to "<!--c-->", 3 to "<?p x?>")) {
            val inserted = when (insert) {
                "asFirstChild" -> null
                "asLeftSibling" -> "<s/>$text"
                "asRightSibling" -> "$text<s/>"
                else -> "<s/>"
            }
            check(client, port, "xml", "<!--c--><r/><?p x?>", key, insert, "<s/>", inserted?.let { rest.replace(text, it) }, 2)
        }
    }

    /** A document that holds nothing takes its first node as a child and has no node to stand beside. */
    @ParameterizedTest
    @ValueSource(strings = ["asFirstChild", "asLeftSibling", "asRightSibling", "replace"])
    fun anEmptyXmlDocumentTakesAFirstChildOnly(insert: String) = withServer { client, port ->
        check(client, port, "xml", "<r/>", 0, insert, "<s/>", if (insert == "asFirstChild") "<s/>" else null, 1)
    }

    /** A node by its key, whether it is an element of an array, and the opening of the container it is. */
    private class JsonTarget(val key: Int, val text: String, val element: Boolean, val container: Char?)

    private val jsonDocument = "{\"o\":{\"i\":1},\"s\":\"x\",\"l\":[\"t\",2,true,null,{\"k\":3},[4]],\"b\":false}"
    private val jsonTargets = listOf(
        JsonTarget(0, jsonDocument, false, '{'), JsonTarget(1, jsonDocument, false, '{'),
        JsonTarget(2, "{\"i\":1}", false, '{'), JsonTarget(3, "1", false, null), JsonTarget(4, "\"x\"", false, null),
        JsonTarget(5, "[\"t\",2,true,null,{\"k\":3},[4]]", false, '['), JsonTarget(6, "\"t\"", true, null),
        JsonTarget(7, "2", true, null), JsonTarget(8, "true", true, null), JsonTarget(9, "null", true, null),
        JsonTarget(10, "{\"k\":3}", true, '{'), JsonTarget(11, "3", false, null), JsonTarget(12, "[4]", true, '['),
        JsonTarget(13, "4", true, null), JsonTarget(14, "false", false, null)
    )

    @ParameterizedTest
    @ValueSource(strings = ["asFirstChild", "asLeftSibling", "asRightSibling"])
    fun aJsonBodyIsInsertedWhereItCanStand(insert: String) = withServer { client, port ->
        for (target in jsonTargets) {
            for (body in listOf("{\"N\":1}", "[9]", "\"S\"", "7", "false", "null")) {
                val text = target.text
                val inserted = when (insert) {
                    "asFirstChild" -> when (target.container) {
                        '[' -> "[$body,${text.substring(1)}"
                        // An object takes the members of an object.
                        '{' -> if (body.startsWith("{")) "${body.dropLast(1)},${text.substring(1)}" else null
                        else -> null
                    }
                    "asLeftSibling" -> if (target.element) "$body,$text" else null
                    else -> if (target.element) "$text,$body" else null
                }
                val expected = inserted?.let { jsonDocument.replace(text, it) }
                check(client, port, "json", jsonDocument, target.key, insert, body, expected)
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["asFirstChild", "asLeftSibling", "asRightSibling"])
    fun anEmptyJsonDocumentTakesAFirstChildOnly(insert: String) = withServer { client, port ->
        for (body in listOf("{\"N\":1}", "[9]", "\"S\"", "7", "false", "null")) {
            check(client, port, "json", "{\"a\":1}", 0, insert, body, if (insert == "asFirstChild") body else null, 1)
        }
    }

    /** The reason names the position, the node and its kind. */
    @Test
    fun theReasonNamesThePositionAndTheNode() = withServer { client, port ->
        create(client, port, "xml", "/db/x", xmlDocument)
        create(client, port, "json", "/dj/j", jsonDocument)
        assertEquals("insert=asFirstChild is not possible at node 7 (COMMENT): "
            + "Inserting a child requires an element or document node!",
            reason(post(client, port, "xml", "/db/x", 7, "ASFIRSTCHILD", "<s/>")))
        assertTrue(reason(post(client, port, "json", "/dj/j", 6, "asFirstChild", "[9]"))
            .startsWith("insert=asFirstChild is not possible at node 6 (STRING_VALUE): "))
        assertTrue(reason(post(client, port, "json", "/dj/j", 0, "asRightSibling", "7"))
            .startsWith("insert=asRightSibling is not possible at node 1 (OBJECT): "))
    }

    private var resources = 0

    /**
     * [expected] is the document after the insertion, or null when the combination is refused. The node [removed]
     * is taken out of the document before.
     */
    private suspend fun check(client: WebClient, port: Int, type: String, document: String, key: Int, insert: String,
                              body: String, expected: String?, removed: Int? = null) {
        val path = "/db$type/r${resources++}"
        val case = "$insert at $key of $document with $body"
        create(client, port, type, path, document)
        if (removed != null) {
            val deleted = client.delete(port, "127.0.0.1", "$path?nodeId=$removed")
                .putHeader("Content-Type", "application/$type").send().coAwait()
            assertEquals(true, deleted.statusCode() in 200..204, deleted.bodyAsString())
        }
        val revision = revisions(client, port, path)
        val before = content(client, port, type, path)
        val answer = post(client, port, type, path, key, insert, body)
        if (expected == null) {
            assertTrue(reason(answer, case).isNotBlank(), case)
            assertEquals(revision, revisions(client, port, path), case)
            assertEquals(before, content(client, port, type, path), case)
            // The next writer is let in, and its revision holds nothing of the refused request.
            // Without a root element the address 0 stands for the first node.
            val position = if (type == "xml" && removed == 2) "asLeftSibling" else "asFirstChild"
            val next = post(client, port, type, path, 0, position, if (type == "xml") "<y/>" else "{\"Y\":1}")
            assertEquals(200, next.statusCode(), case)
            assertEquals(revision + 1, revisions(client, port, path), case)
            val after = content(client, port, type, path)
            if (removed == 1) {
                assertEquals(if (type == "xml") "<y/>" else "{\"Y\":1}", after, case)
            } else {
                assertEquals(before, after.replace("<y/>", "").replace("\"Y\":1,", ""), case)
            }
        } else {
            assertEquals(200, answer.statusCode(), case + ": " + answer.bodyAsString())
            assertEquals(revision + 1, revisions(client, port, path), case)
            assertEquals(expected, content(client, port, type, path), case)
        }
    }

    private fun reason(answer: HttpResponse<Buffer>, case: String = ""): String {
        assertEquals(400, answer.statusCode(), case + ": " + answer.bodyAsString())
        val error = requireNotNull(answer.bodyAsJsonObject())
        assertEquals(400, error.getInteger("statusCode"), case)
        return requireNotNull(error.getString("message"))
    }

    private suspend fun create(client: WebClient, port: Int, type: String, path: String, document: String) {
        val created = client.put(port, "127.0.0.1", path).putHeader("Content-Type", "application/$type")
            .sendBuffer(Buffer.buffer(document)).coAwait()
        assertEquals(201, created.statusCode(), created.bodyAsString())
    }

    private suspend fun post(client: WebClient, port: Int, type: String, path: String, key: Int, insert: String,
                             body: String) =
        client.post(port, "127.0.0.1", "$path?nodeId=$key&insert=$insert")
            .putHeader("Content-Type", "application/$type").sendBuffer(Buffer.buffer(body)).coAwait()

    /** The document as the server answers it, without the wrapper and the node keys of an XML answer. */
    private suspend fun content(client: WebClient, port: Int, type: String, path: String): String {
        val answer = client.get(port, "127.0.0.1", path).putHeader("Accept", "application/$type").send().coAwait()
        assertEquals(200, answer.statusCode(), answer.bodyAsString())
        return (answer.bodyAsString() ?: "").replace(Regex("</?rest:(sequence|item)[^>]*>| rest:id=\"\\d+\""), "")
    }

    private suspend fun revisions(client: WebClient, port: Int, path: String): Int {
        val history = client.get(port, "127.0.0.1", "$path/history").send().coAwait()
        assertEquals(200, history.statusCode(), history.bodyAsString())
        return requireNotNull(history.bodyAsJsonObject()).getJsonArray("history").size()
    }

    private fun withServer(block: suspend (WebClient, Int) -> Unit): Unit =
        runBlocking { OfflineRestServer.withHttp(directory, block) }
}
