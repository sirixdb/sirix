package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Instant

@Verifies("REST-405")
@Tag("offline")
@Timeout(120)
class QueryNodeIdentityTest {
    @TempDir
    lateinit var directory: Path

    private val doc = "jn:doc('shop','products')"

    @Test
    fun storedNodesCarryTheirTransactionIdentity() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", """[{"name":"apple"},["child"],"text",42,true,null]""")
            val items = "(\$doc[0], \$doc[1], \$doc[0].name, \$doc[2], \$doc[3], \$doc[4], \$doc[5])"
            val query = "let \$doc := $doc return $items"
            val keysQuery = "let \$doc := $doc for \$item in $items return sdb:nodekey(\$item)"
            val baseline = rest(post(client, port, query))
            val keys = rest(post(client, port, keysQuery))
            val results = rest(post(client, port, query, JsonObject().put("nodeIdentity", true)))
            assertEquals(7, results.size())
            for (index in 0 until results.size()) {
                val wrapper = results.getJsonObject(index)
                assertIdentity(wrapper, "shop", "products", 1)
                assertEquals(keys.getLong(index), wrapper.getLong("nodeKey"))
                assertEquals(baseline.getJsonObject(index), withoutIdentity(wrapper))
            }
        }
    }

    @Test
    fun temporalItemsKeepTheKeyAndUseTheirOwnRevision() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", """[{"name":"apple"}]""")
            assertEquals("""{"rest":[]}""", post(client, port, "replace json value of $doc[0].name with 'pear'",
                JsonObject().put("nodeIdentity", true)).bodyAsString())
            assertEquals("""{"rest":[]}""", post(client, port, "replace json value of $doc[0].name with 'plum'").bodyAsString())
            val key = rest(post(client, port, "sdb:nodekey($doc[0])")).getLong(0)
            val query = "for \$item in jn:all-times($doc) return \$item[0]"
            val results = rest(post(client, port, query, JsonObject().put("nodeIdentity", true)))
            assertEquals(3, results.size())
            listOf("apple", "pear", "plum").forEachIndexed { index, value ->
                val wrapper = results.getJsonObject(index)
                assertIdentity(wrapper, "shop", "products", index + 1)
                assertEquals(key, wrapper.getLong("nodeKey"))
                assertEquals(value, wrapper.getJsonObject("revision").getString("name"))
            }
        }
    }

    @Test
    fun resourceNamesComeFromEachItemAndAreJsonStrings() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", "[1]")
            val otherDatabase = "other\"shop"
            val otherResource = "other\"products"
            create(client, port, "/other%22shop/other%22products", "[2]")
            val query = "($doc, jn:doc('$otherDatabase','$otherResource'))"
            val response = client.get(port, "localhost", "/").addQueryParam("query", query)
                .addQueryParam("nodeIdentity", "true").send().coAwait()
            val wrappers = rest(response)
            assertEquals(2, wrappers.size())
            assertIdentity(wrappers.getJsonObject(0), "shop", "products", 1)
            assertIdentity(wrappers.getJsonObject(1), otherDatabase, otherResource, 1)
        }
    }

    @Test
    fun storedArraySlicesKeepTheirShapeAndWindowPosition() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", """[{"name":"apple"},"pear",42,true,null]""")
            val slice = "jn:doc('shop','products', 1)[1:4]"
            assertEquals(200, post(client, port, "delete json $doc[0]").statusCode())
            val query = "($doc, $slice, $doc[1:1], 7)"
            val options = JsonObject().put("nodeIdentity", true)
            val results = rest(post(client, port, query, options.copy()))
            assertEquals(4, results.size())
            assertIdentity(results.getJsonObject(0), "shop", "products", 2)
            assertEquals(JsonArray().add("pear").add(42).add(true), results.getJsonArray(1))
            assertEquals(JsonArray(), results.getJsonArray(2))
            assertEquals(7, results.getInteger(3))

            val window = JsonObject().put("startResultSeqIndex", 1).put("endResultSeqIndex", 2)
            val baseline = post(client, port, query, window.copy())
            val page = post(client, port, query, window.mergeIn(options))
            assertEquals(200, page.statusCode(), page.bodyAsString())
            assertEquals(baseline.bodyAsString(), page.bodyAsString())
            assertEquals("true", page.getHeader(QuerySnapshot.MORE_HEADER))
        }
    }

    @Test
    @Verifies("REST-230")
    fun urlOptionTakesPrecedenceAndEachCarrierHasItsOwnValues() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", "[42]")
            val baseline = post(client, port, doc).bodyAsString()
            for (value in listOf(false, null)) {
                val response = post(client, port, doc, JsonObject().put("nodeIdentity", value))
                assertEquals(200, response.statusCode(), response.bodyAsString())
                assertEquals(baseline, response.bodyAsString())
            }
            for (value in listOf("true", 1, JsonObject(), JsonArray())) {
                val response = post(client, port, doc, JsonObject().put("nodeIdentity", value))
                assertEquals(400, response.statusCode(), response.bodyAsString())
            }
            val off = post(client, port, doc, JsonObject().put("nodeIdentity", true), "false")
            assertEquals(baseline, off.bodyAsString())
            val refused = post(client, port, doc, JsonObject().put("nodeIdentity", true), "garbage")
            assertEquals(400, refused.statusCode(), refused.bodyAsString())
            for (value in listOf("true", "")) {
                val enabled = post(client, port, doc, JsonObject().put("nodeIdentity", false), value)
                assertIdentity(rest(enabled).getJsonObject(0), "shop", "products", 1)
            }
        }
    }

    @Test
    fun pagedResourceQueriesIncludeIdentityForGetAndPost() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", """[{"name":"apple"},{"name":"pear"}]""")
            val query = "$doc[]"
            val baseline = rest(post(client, port, query))
            val response = client.get(port, "localhost", "/shop/products")
                .addQueryParam("query", query)
                .addQueryParam("startResultSeqIndex", "1")
                .addQueryParam("endResultSeqIndex", "1")
                .addQueryParam("nodeIdentity", "true").send().coAwait()
            val wrapper = rest(response).getJsonObject(0)
            assertIdentity(wrapper, "shop", "products", 1)
            assertEquals(baseline.getJsonObject(1), withoutIdentity(wrapper))
            assertEquals("false", response.getHeader(QuerySnapshot.MORE_HEADER))
            val body = JsonObject().put("query", query).put("nodeIdentity", true)
                .put("startResultSeqIndex", 1).put("endResultSeqIndex", 1)
            val posted = client.post(port, "localhost", "/shop/products")
                .putHeader("content-type", "text/plain").putHeader("accept", "application/json")
                .sendBuffer(body.toBuffer()).coAwait()
            assertEquals(200, posted.statusCode(), posted.bodyAsString())
            assertEquals(response.bodyAsString(), posted.bodyAsString())

            val rawMembers = rest(response).getJsonObject(0).fieldNames().toList()
            assertEquals(listOf("revisionNumber", "revisionTimestamp", "database", "resource", "nodeKey", "revision"), rawMembers)
            val memberIndentation = response.bodyAsString()!!.lineSequence().mapNotNull { line ->
                val trimmed = line.trimStart()
                if (rawMembers.any { trimmed.startsWith("\"$it\"") }) line.length - trimmed.length else null
            }.toList()
            assertEquals(6, memberIndentation.size)
            assertTrue(memberIndentation.first() > 0)
            assertEquals(1, memberIndentation.distinct().size)
        }
    }

    @Test
    fun computedResultsAreByteIdenticalAndPlanKeepsItsEnvelope() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, "/shop/products", """[{"name":"apple"}]""")
            val computed = """({"value":$doc[0]}, [1,2], ([7,8,9])[1:2], 7, "text", true, null)"""
            val enabled = JsonObject().put("nodeIdentity", true)
            val baseline = post(client, port, computed)
            assertEquals(JsonObject("""{"rest":[{"value":{"name":"apple"}},[1,2],[8],7,"text",true,null]}"""),
                baseline.bodyAsJsonObject())
            assertEquals(baseline.bodyAsString(), post(client, port, computed, enabled.copy()).bodyAsString())

            val planOnly = post(client, port, doc, JsonObject().put("plan", true)).bodyAsJsonObject()!!
            val planWithIdentity = post(client, port, doc, enabled.put("plan", true)).bodyAsJsonObject()!!
            assertEquals(setOf("results", "plan"), planWithIdentity.fieldNames())
            assertNotNull(planOnly.getValue("plan"))
            assertEquals(planOnly.getValue("plan"), planWithIdentity.getValue("plan"))
            val wrapper = planWithIdentity.getJsonObject("results").getJsonArray("rest").getJsonObject(0)
            assertIdentity(wrapper, "shop", "products", 1)
            assertEquals(planOnly.getJsonObject("results").getJsonArray("rest").getJsonObject(0), withoutIdentity(wrapper))
        }
    }

    @Test
    fun xmlQueryResultsIgnoreIdentity() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val accept = "application/xml"
            create(client, port, "/xml/records", "<records><item/></records>", accept)
            val query = "xn:doc('xml','records')"
            val baseline = post(client, port, query, accept = accept)
            assertEquals(200, baseline.statusCode(), baseline.bodyAsString())
            assertTrue(baseline.bodyAsString()!!.contains("<records"), baseline.bodyAsString())
            val enabled = post(client, port, query, JsonObject().put("nodeIdentity", true), accept = accept)
            assertEquals(200, enabled.statusCode(), enabled.bodyAsString())
            assertEquals(baseline.bodyAsString(), enabled.bodyAsString())
        }
    }

    private fun assertIdentity(wrapper: JsonObject, database: String, resource: String, revision: Int) {
        assertEquals(listOf("revisionNumber", "revisionTimestamp", "database", "resource", "nodeKey", "revision"),
            wrapper.fieldNames().toList())
        assertEquals(database, wrapper.getString("database"))
        assertEquals(resource, wrapper.getString("resource"))
        assertEquals(revision, wrapper.getInteger("revisionNumber"))
        Instant.parse(wrapper.getString("revisionTimestamp"))
        assertNotNull(wrapper.getLong("nodeKey"))
    }

    private fun withoutIdentity(wrapper: JsonObject): JsonObject = wrapper.copy().apply {
        remove("database")
        remove("resource")
        remove("nodeKey")
    }

    private fun rest(response: HttpResponse<Buffer>): JsonArray {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()!!.getJsonArray("rest")
    }

    private suspend fun create(client: WebClient, port: Int, path: String, value: String, mediaType: String = "application/json") {
        val response = client.put(port, "localhost", path).putHeader("content-type", mediaType)
            .sendBuffer(Buffer.buffer(value)).coAwait()
        assertTrue(response.statusCode() in 200..201, response.bodyAsString())
    }

    private suspend fun post(
        client: WebClient, port: Int, query: String, options: JsonObject = JsonObject(), urlOption: String? = null,
        accept: String = "application/json"
    ): HttpResponse<Buffer> {
        val request = client.post(port, "localhost", "/").putHeader("accept", accept)
        if (urlOption != null) request.addQueryParam("nodeIdentity", urlOption)
        return request.sendJsonObject(options.put("query", query)).coAwait()
    }
}
