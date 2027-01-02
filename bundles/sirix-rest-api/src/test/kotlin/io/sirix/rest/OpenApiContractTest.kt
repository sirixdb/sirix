package io.sirix.rest

import io.sirix.rest.crud.DescendantCountRestSupport
import io.sirix.rest.crud.OfflineRestServer
import io.sirix.spec.Verifies
import io.vertx.core.MultiMap
import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-101 (spec/REST-api.md#rest-101--one-rest-schema-baseline): the served schema carries the
 * version of the build, and the check the REST suites run their responses through does reject a
 * response the schema does not describe.
 */
@Tag("offline")
@Timeout(120)
class OpenApiContractTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun servedSchemaCarriesTheProjectVersion() = runBlocking {
        val version = requireNotNull(System.getProperty("sirix.projectVersion")) { "the Gradle test task sets it" }
        OfflineRestServer.withHttp(directory) { client, port ->
            val served = client.get(port, HOST, "/openapi.yaml").send().coAwait()
            assertEquals(200, served.statusCode())
            val info = DescendantCountRestSupport.objectAt(
                DescendantCountRestSupport.openApi(served.bodyAsString()!!), "info")
            assertEquals(version, info["version"])
        }
    }

    @Test
    fun aDescribedResponseIsAccepted() {
        check("GET", "/db/res/diff?first-revision=1", 400, ERROR)
        check("GET", "/db/res?nodeId=1", 200, """{"any":["stored",1,null]}""", "ETag" to TOKEN)
        check("GET", "/db/res?withMetaData=true", 200, """{"metadata":{"nodeKey":1,"hash":"00000000000000ff"},"value":1}""")
        check("HEAD", "/db/res", 404, null)
        check("DELETE", "/db/res", 204, null)
        check("DELETE", "/db/res?nodeId=1", 204, null, "ETag" to TOKEN)
        check("POST", "/db/res?insert=asFirstChild", 200, null, "ETag" to TOKEN)
        check("OPTIONS", "/no/such/documented/path", 204, null)
        check("DELETE", "", 204, null) // an absolute URI without a path addresses the root
        check("GET", "/db/res?withMetaData=true", 200, "null")
    }

    @Test
    fun aResponseTheSchemaDoesNotDescribeIsRejected() {
        rejected("no path") { check("GET", "/db/res/unknown", 200, "{}") }
        rejected("no operation") { check("PUT", "/db/res/diff", 200, "{}") }
        rejected("undocumented status") { check("GET", "/db/res/diff", 418, ERROR) }
        rejected("violates") { check("GET", "/db/res/diff", 400, """{"statusCode":"400","message":"m"}""") }
        rejected("violates") { check("GET", "/db/res/diff", 200, "null") }
        rejected("body is missing") { check("GET", "/db/res/diff", 400, "") }
        rejected("body is missing") { check("GET", "/db/res", 200, null) }
        rejected("undocumented body") { check("GET", "/db/res/diff", 400, "bad", "Content-Type" to "text/plain") }
        rejected("undocumented body") { check("DELETE", "/db/res", 204, "{}") }
        rejected("header ETag") { check("GET", "/db/res", 200, "{}", "ETag" to "00000000000000ff") }
        rejected("header ETag") { check("DELETE", "/db/res?nodeId=1", 204, null, "ETag" to "42") }
        rejected("undocumented header") { check("DELETE", "/db/res", 204, null, "Sirix-Result-More" to "false") }
        rejected("undocumented header") { check("GET", "/db/res/diff", 400, ERROR, "Sirix-Snapshot" to "t") }
    }

    /** REST-227: a client finds in the schema how to ask for the indented form, wherever it can get XML. */
    @Test
    @Verifies("REST-227")
    fun everyRouteThatAnswersXmlNamesPrettyPrint() {
        val answeringXml = DocumentedOperation.all.filter { "application/xml" in it.answerTypes }
        assertEquals(
            setOf("listDatabasesOrQuery", "executeQuery", "getResource", "createResource", "updateOrQueryResource"),
            answeringXml.map { it.id }.toSet()
        )
        assertEquals(emptyList<String>(), answeringXml.filter { "prettyPrint" !in it.queryParameters }.map { it.id })
    }

    /** Any stored JSON is a valid read, so the request selects the alternative the body must have. */
    @Test
    fun aReadIsHeldAgainstTheRepresentationItAskedFor() {
        val decimalHash = """{"metadata":{"nodeKey":1,"hash":"42"},"value":1}"""
        check("GET", "/db/res", 200, decimalHash)
        rejected("violates") { check("GET", "/db/res?withMetaData=true", 200, decimalHash) }
        rejected("violates") { check("GET", "/db/res?query=1", 200, "[1]") }
        rejected("violates") { check("GET", "/db/res/diff?format=tree&first-revision=1&second-revision=2", 200, "{}") }
    }

    @Test
    fun onlyThePageBehindTheSubtreeRootCarriesNoMetadata() {
        val page = "/db/res?withMetaData=nodeKey&nextTopLevelNodes=2&nodeId=5&startNodeKey="
        check("GET", page + "5", 200, """{"value":[]}""")
        rejected("metadata") { check("GET", page + "6", 200, """{"value":[]}""") }
        rejected("violates") { check("GET", page + "5", 200, """{"value":[1]}""") }
    }

    /** A range covering more than one revision answers the envelope; one revision stays unwrapped. */
    @Test
    fun aMultiRevisionReadIsHeldAgainstTheEnvelope() {
        val envelope = """{"sirix":[{"revisionNumber":1,"revision":{"a":1}},{"revisionNumber":2,"revision":null}]}"""
        check("GET", "/db/res?nodeId=0&start-revision=1&end-revision=2", 200, envelope)
        check("GET", "/db/res?start-revision=1&end-revision=1&withMetaData=true", 200, PLAIN_METADATA)
        rejected("violates") { check("GET", "/db/res?start-revision=1&end-revision=2", 200, """{"a":1}""") }
        rejected("violates") { check("GET", "/db/res?start-revision=1&end-revision=2&withMetaData=true", 200, PLAIN_METADATA) }
        rejected("violates") { check("GET", "/db/res?start-revision=1&end-revision=3", 200, """{"sirix":{}}""") }
        // The timestamp range resolves against the stored commits, so the URI does not say how
        // many revisions it covers (REST-101 gap note).
        check("GET", "/db/res?start-revision-timestamp=2020-01-01&end-revision-timestamp=2020-01-02", 200, """{"a":1}""")
    }

    /** `plan=true` wraps a query result, and a window makes the server ignore it again. */
    @Test
    fun aPlanRequestIsHeldAgainstThePlanWrapper() {
        val plain = """{"rest":[1]}"""
        val wrapped = """{"results":{"rest":[1]},"plan":{"op":"Start"}}"""
        check("GET", "/db/res?query=1&plan=true", 200, wrapped)
        check("GET", "/db/res?query=1&plan=true&planStage=candidates", 200, """{"results":{"rest":[1]},"plan":null}""")
        check("GET", "/db/res?query=1", 200, plain)
        check("GET", "/db/res?query=1&plan=true&startResultSeqIndex=0", 200, wrapped)
        check("GET", "/db/res?query=1&plan=false", 200, plain)
        // An empty `query` falls back to the stored document, as openapi.yaml records.
        check("GET", "/db/res?query=", 200, """{"a":1}""")
        check("GET", "/db/res?query", 200, """{"a":1}""")
        rejected("violates") { check("GET", "/db/res?query=1&plan=true", 200, plain) }
        rejected("violates") { check("GET", "/db/res?query=1", 200, wrapped) }
        rejected("violates") { check("GET", "/db/res?query=1&plan=true&startResultSeqIndex=0", 200, plain) }
    }

    /** `GET /` lists databases or answers a query; which one is the request's choice, not the body's. */
    @Test
    fun theRootRouteIsHeldAgainstTheRepresentationItAskedFor() {
        val listing = """{"databases":[{"name":"db","type":"json"}]}"""
        val result = """{"rest":[1]}"""
        val planned = """{"results":{"rest":[1]},"plan":null}"""
        check("GET", "/", 200, listing)
        check("GET", "/?withResources=true", 200, listing)
        check("GET", "/?query=1", 200, result)
        check("GET", "/?query=1&plan=true", 200, planned)
        check("GET", "/?query=1&plan=true&startResultSeqIndex=0", 200, planned)
        // An empty `query` falls back to the listing, as openapi.yaml records.
        check("GET", "/?query=", 200, listing)
        check("GET", "/?query", 200, listing)
        rejected("violates") { check("GET", "/", 200, result) }
        rejected("violates") { check("GET", "/?query=", 200, result) }
        rejected("violates") { check("GET", "/?query=&plan=true", 200, planned) }
        rejected("violates") { check("GET", "/?query=1", 200, listing) }
        rejected("violates") { check("GET", "/?query=1&plan=true", 200, result) }
        rejected("violates") { check("GET", "/?query=1", 200, planned) }
    }

    @Test
    fun theClientFailsTheRequestThatReceivedAnUndescribedResponse() = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val server = vertx.createHttpServer()
                .requestHandler { it.response().setStatusCode(if (it.uri() == "/health") 418 else 204).end() }
                .listen(0).coAwait()
            val client = OpenApiResponses.client(vertx)
            assertEquals(204, client.delete(server.actualPort(), HOST, "/db/res").send().coAwait().statusCode())
            val failure = assertThrows<AssertionError> {
                runBlocking { client.get(server.actualPort(), HOST, "/health").send().coAwait() }
            }
            assertTrue(failure.message!!.contains("undocumented status"), failure.message)
        } finally {
            vertx.close().coAwait()
        }
    }

    private fun check(method: String, uri: String, status: Int, body: String?, vararg headers: Pair<String, String>) {
        val all = MultiMap.caseInsensitiveMultiMap()
        if (!body.isNullOrEmpty()) all["Content-Type"] = "application/json"
        for ((name, value) in headers) all[name] = value
        OpenApiResponses.check(method, uri, status, all, body)
    }

    private fun rejected(reason: String, response: () -> Unit) {
        val failure = assertThrows<AssertionError> { response() }
        assertTrue(failure.message!!.contains(reason), failure.message)
    }

    private companion object {
        const val HOST = "127.0.0.1"
        /** A conditional-write token in the strong entity-tag form of REST-205. */
        const val TOKEN = "\"00000000000000ff.2\""
        const val ERROR = """{"statusCode":400,"message":"m"}"""
        const val PLAIN_METADATA = """{"metadata":{"nodeKey":1},"value":1}"""
    }
}
