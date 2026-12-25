package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.access.node.xml.XmlTrees
import io.sirix.access.node.xml.XmlTrees.Element
import io.sirix.access.node.xml.XmlTrees.Tree
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import org.junit.jupiter.api.Assertions.assertEquals
import java.nio.file.Files

/**
 * JAPI-309 through the REST API: an XML fragment sent to `POST /{database}/{resource}` is stored node
 * by node as an import defines it, in every insertion mode and whatever encoding its XML declaration
 * names, because the request body is decoded before the declaration is read.
 */
@Tag("offline")
class XmlInsertedFragmentProperty {

    data class Insertion(val tree: Tree, val mode: String, val declaration: String)

    /** One server for many insertions, each into a resource of its own. */
    @Verifies("JAPI-309")
    @Property(tries = 3)
    fun aFragmentIsStoredAsAnImportDefines(@ForAll("insertions") insertions: List<Insertion>) {
        val directory = Files.createTempDirectory("xml-inserted-fragment")
        try {
            runBlocking {
                OfflineRestServer.withHttp(directory) { client, port ->
                    insertions.forEachIndexed { index, insertion ->
                        send(client, "PUT", port, "/db/r$index", "<root><anchor/></root>", 201)
                        send(client, "POST", port, "/db/r$index?nodeId=2${insertion.mode}",
                            insertion.declaration + XmlTrees.toXml(insertion.tree), 200)
                    }
                }
            }
            Databases.openXmlDatabase(directory.resolve("sirix-data").resolve("db")).use { database ->
                insertions.forEachIndexed { index, insertion ->
                    database.beginResourceSession("r$index").use { session ->
                        session.beginNodeReadOnlyTrx().use { reader ->
                            reader.moveToFirstChild()
                            assertEquals(XmlTrees.inScope(expected(insertion), mapOf()),
                                XmlTrees.inScope(XmlTrees.read(reader, reader.nodeKey), mapOf()), insertion.toString())
                        }
                    }
                }
            }
        } finally {
            directory.toFile().deleteRecursively()
        }
    }

    private suspend fun send(client: WebClient, method: String, port: Int, uri: String, xml: String, status: Int) {
        val request = if (method == "PUT") client.put(port, "127.0.0.1", uri) else client.post(port, "127.0.0.1", uri)
        val response = request.putHeader("Content-Type", "application/xml").sendBuffer(Buffer.buffer(xml)).coAwait()
        assertEquals(status, response.statusCode(), "${response.bodyAsString()}\n$xml")
    }

    private fun expected(insertion: Insertion): Tree {
        val anchor = element("anchor")
        val stored = XmlTrees.asImported(XmlTrees.asWritten(insertion.tree))
        return when (insertion.mode) {
            "&insert=asFirstChild" -> element("root", element("anchor", stored))
            "&insert=asLeftSibling" -> element("root", stored, anchor)
            "&insert=asRightSibling" -> element("root", anchor, stored)
            else -> element("root", stored)
        }
    }

    private fun element(name: String, vararg children: Tree): Tree =
        Element(QNm(name), listOf(), listOf(), listOf(*children))

    @Provide
    fun insertions(): Arbitrary<List<Insertion>> = Combinators.combine(
        XmlTrees.boundElements(),
        Arbitraries.of("&insert=asFirstChild", "&insert=asLeftSibling", "&insert=asRightSibling", "&insert=replace", ""),
        Arbitraries.of("", "<?xml version='1.0' encoding='UTF-8'?>", "<?xml version='1.0' encoding='ISO-8859-1'?>",
            "<?xml version='1.0' encoding='UTF-16'?>")
    ).`as`(::Insertion).list().ofSize(40)
}
