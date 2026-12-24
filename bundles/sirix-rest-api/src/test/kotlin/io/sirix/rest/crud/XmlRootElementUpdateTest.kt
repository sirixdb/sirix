package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.xml.XmlNodeReadOnlyTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.node.NodeKind
import io.sirix.rest.NoneAuth
import io.sirix.rest.OpenApiResponses
import io.sirix.rest.coroutineHandler
import io.sirix.rest.crud.xml.XmlUpdate
import io.sirix.rest.routerFailureHandler
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.nio.file.Path

/**
 * JAPI-304 (spec/JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element) through the
 * update request: an element is inserted beside a comment or a processing instruction of a document
 * without a root element, and a second root element is refused and commits nothing.
 */
@Tag("offline")
@Timeout(120)
@Verifies("JAPI-304")
class XmlRootElementUpdateTest {
    @TempDir
    lateinit var location: Path

    @ParameterizedTest
    @CsvSource(
        delimiter = '|',
        value = [
            "0|asLeftSibling|<s><!--c--><?p x?>",
            "0|asRightSibling|<!--c--><s><?p x?>",
            "1|asLeftSibling|<!--c--><s><?p x?>",
            "1|asRightSibling|<!--c--><?p x?><s>",
        ]
    )
    fun anElementIsInsertedIntoADocumentWithoutARootElement(child: Int, insert: String, expected: String) =
        runBlocking {
            val keys = createResource(withRoot = false)
            assertEquals(200, update(keys[child], insert))
            assertEquals(2, revision())
            assertEquals(expected, document())
        }

    /** The children are a comment, the root element and an instruction. */
    @ParameterizedTest
    @CsvSource(
        "0,asLeftSibling", "0,asRightSibling", "1,asLeftSibling", "1,asRightSibling",
        "2,asLeftSibling", "2,asRightSibling"
    )
    fun aSecondRootElementIsRefusedAndCommitsNothing(child: Int, insert: String) = runBlocking {
        val keys = createResource(withRoot = true)
        val status = update(keys[child], insert)
        assertTrue(status >= 400, "status $status")
        assertEquals(1, revision())
        assertEquals("<!--c--><r><?p x?>", document())
    }

    /** Commits one revision with a comment and an instruction around the root; returns the children's keys. */
    private fun createResource(withRoot: Boolean): List<Long> {
        val path = location.resolve("db")
        Databases.createXmlDatabase(DatabaseConfiguration(path))
        return Databases.openXmlDatabase(path).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").hashType(HashType.NONE).build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { wtx ->
                    wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r/>"), XmlNodeTrx.Commit.No)
                    val root = wtx.nodeKey
                    wtx.insertCommentAsLeftSibling("c")
                    wtx.moveTo(root)
                    wtx.insertPIAsRightSibling("p", "x")
                    if (!withRoot) {
                        wtx.moveTo(root)
                        wtx.remove()
                    }
                    wtx.commit()
                }
                session.beginNodeReadOnlyTrx().use { rtx -> children(rtx) { it.nodeKey } }
            }
        }
    }

    private fun <T> children(rtx: XmlNodeReadOnlyTrx, read: (XmlNodeReadOnlyTrx) -> T): List<T> {
        val children = ArrayList<T>()
        rtx.moveToDocumentRoot()
        var child = rtx.moveToFirstChild()
        while (child) {
            children.add(read(rtx))
            child = rtx.moveToRightSibling()
        }
        return children
    }

    private fun document(): String =
        Databases.openXmlDatabase(location.resolve("db")).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeReadOnlyTrx().use { rtx ->
                    children(rtx) {
                        when (it.kind) {
                            NodeKind.COMMENT -> "<!--${it.value}-->"
                            NodeKind.PROCESSING_INSTRUCTION -> "<?${it.name.localName} ${it.value}?>"
                            else -> "<${it.name.localName}>"
                        }
                    }.joinToString("")
                }
            }
        }

    private fun revision(): Int =
        Databases.openXmlDatabase(location.resolve("db")).use { db ->
            db.beginResourceSession("res").use { it.mostRecentRevisionNumber }
        }

    private suspend fun update(nodeKey: Long, insert: String): Int {
        val vertx = Vertx.vertx()
        val client: WebClient = OpenApiResponses.client(vertx)
        try {
            val user = NoneAuth.createUser()
            val router = Router.router(vertx)
            router.post("/:database/:resource")
                .handler(BodyHandler.create())
                .handler { ctx -> ctx.put("user", user); ctx.next() }
                .coroutineHandler(CoroutineScope(vertx.dispatcher())) { XmlUpdate(location).handle(it) }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            try {
                val response = client.post(server.actualPort(), "localhost", "/db/res?nodeId=$nodeKey&insert=$insert")
                    .sendBuffer(Buffer.buffer("<s/>")).coAwait()
                return response.statusCode()
            } finally {
                server.close().coAwait()
            }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }
}
