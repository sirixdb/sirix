package io.sirix.rest

import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.io.IOStorage
import io.sirix.rest.crud.DescendantCountRestSupport
import io.sirix.rest.crud.OfflineRestServer
import io.sirix.spec.Verifies
import io.sirix.utils.CommitTimestamps
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.multipart.MultipartForm
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.URLEncoder
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption

/**
 * REST-101: the schema promises nothing the server does not do.
 *
 * [OpenApiResponses] refuses an answer the schema does not describe. This suite holds the other
 * direction: every status `openapi.yaml` documents has a request here that a running server answers
 * with it. The cases are read from the schema, so a status documented without a request fails.
 */
@Tag("offline")
@Timeout(120)
internal class RestOpenApiConformance {
    @TempDir
    lateinit var directory: Path

    /** A running server that authenticates, holding `db/res` at revision 2 as [provider]'s user with every role. */
    private class Exchange(val directory: Path, val client: WebClient, val port: Int, val provider: OfflineIdentityProvider) {
        val store: Path = directory.resolve("sirix-data")
        var token: String? = provider.accessToken(OfflineIdentityProvider.ALL_ROLES)

        suspend fun send(method: String, uri: String, body: String? = null, type: String = JSON,
                         vararg headers: Pair<String, String>): HttpResponse<Buffer> {
            val request = client.request(HttpMethod.valueOf(method), port, HOST, uri).followRedirects(false).timeout(LIMIT_MS)
            token?.let { request.putHeader("Authorization", "Bearer $it") }
            headers.forEach { (name, value) -> request.putHeader(name, value) }
            if (body == null) return request.send().coAwait()
            return request.putHeader("Content-Type", type).sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun upload(uri: String, vararg names: String, document: String = "[1]"): HttpResponse<Buffer> {
            val form = MultipartForm.create().attribute("field", "value")
            for (name in names) form.textFileUpload("file", name, Buffer.buffer(document), JSON)
            val request = client.post(port, HOST, uri).putHeader("Authorization", "Bearer $token").timeout(LIMIT_MS)
            return request.sendMultipartForm(form).coAwait()
        }

        suspend fun entityTag(): String = head("").getHeader("ETag")!!

        suspend fun head(parameters: String): HttpResponse<Buffer> = send("HEAD", RESOURCE + parameters, null, JSON, "Accept" to JSON)

        /** Everything below the storage root becomes unreadable. */
        fun damageDatabase() {
            Files.write(store.resolve("db").resolve("dbsetting.obj"), byteArrayOf(0))
        }

        fun removeStorageRoot() {
            store.toFile().deleteRecursively()
        }

        /** No database can be created or opened below the storage root. */
        fun blockStorageRoot() {
            removeStorageRoot()
            Files.createFile(store)
        }

        fun requirePreconditions() {
            ResourceConfiguration.publishRequirePreconditions(store.resolve("db/resources/res"), true)
        }

        /** Leaves of revision 1 what retention leaves: its timestamp, and no readable root. */
        fun pruneFirstRevision() {
            val timestamp = Databases.openJsonDatabase(store.resolve("db")).use { database ->
                database.beginResourceSession("res").use { session -> session.beginNodeReadOnlyTrx(1).use { it.revisionTimestamp } }
            }
            val record = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE)
            IOStorage.writePrunedRevisionRecord(record, CommitTimestamps.toEpochMicros(timestamp))
            record.flip()
            val revisions = store.resolve("db/resources/res/data").resolve(IOStorage.REVISIONS_FILENAME)
            FileChannel.open(revisions, StandardOpenOption.WRITE).use { it.write(record, IOStorage.revisionsFileOffset(1)) }
            Databases.clearGlobalCaches()
        }
    }

    /** How to provoke one status: the server's settings and the requests, the last of which is judged. */
    private class Scenario(val configuration: JsonObject = JsonObject(), val run: suspend Exchange.() -> HttpResponse<Buffer>)

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("documentedStatuses")
    @Verifies("REST-101")
    fun aDocumentedStatusIsOneTheServerGives(operation: DocumentedOperation, status: Int) = runBlocking {
        val scenario = scenarioOf(operation, status) ?: error("openapi.yaml documents $status for $operation; no request here provokes it")
        serve(scenario.configuration) {
            createHistory()
            val response = scenario.run(this)
            assertEquals(status, response.statusCode(), response.bodyAsString())
        }
    }

    @Test
    @Verifies("REST-101")
    fun theServedRoutesAreTheDocumentedOperations() = runBlocking {
        val served = HashSet<String>()
        OfflineRestServer.withHttp(directory, JsonObject(), { served += routesOf(it) }) { _, _ -> }
        assertEquals(DocumentedOperation.all.map { "${it.method} ${it.path}" }.toSortedSet(), served.toSortedSet())
    }

    /** Every shape of credentials that the schema of a media type names is one `POST /token` reads. */
    @ParameterizedTest
    @ValueSource(strings = [JSON, FORM])
    @Verifies("REST-101")
    fun theDocumentedTokenRequestsAreRead(type: String) = runBlocking {
        val documented = (bodySchema("/token", type)["properties"] as Map<*, *>).keys
        val shapes = listOf(
            "PASSWORD" to mapOf("username" to "view", "password" to OfflineIdentityProvider.PASSWORD),
            "PASSWORD" to mapOf("refresh_token" to "refresh:view"),
            "AUTH_CODE" to mapOf("code" to "view", "redirect_uri" to "http://$HOST/callback", "response_type" to "code"),
        ).filter { (_, shape) -> documented.containsAll(shape.keys) }
        assertTrue(shapes.isNotEmpty(), "$type documents no usable credentials: $documented")
        assertEquals(documented, shapes.flatMap { it.second.keys }.toSet(), "every documented member belongs to a shape")
        for ((flow, shape) in shapes) {
            serve(JsonObject().put("oAuthFlowType", flow)) {
                token = null
                val body = if (type == JSON) JsonObject(shape).encode() else form(shape)
                val response = send("POST", "/token", body, type)
                assertEquals(200, response.statusCode(), "$type ${shape.keys}: ${response.bodyAsString()}")
            }
        }
    }

    @Test
    @Verifies("REST-101")
    fun theDocumentedLogoutRequestRevokesBothTokens() = runBlocking {
        serve(JsonObject()) {
            token = null
            val issued = """{"access_token":"a","refresh_token":"b"}"""
            for (body in listOf(logoutBody(), issued, """{"principal":$issued}""")) {
                provider.revoked.clear()
                val response = send("POST", "/logout", body)
                assertEquals(200, response.statusCode(), "$body: ${response.bodyAsString()}")
                assertEquals(2, provider.revoked.size, "$body: the access token and the refresh token: ${provider.revoked}")
            }
            provider.revoked.clear()
            assertEquals(200, send("POST", "/logout", """{"access_token":"only"}""").statusCode())
            assertEquals(setOf("only"), provider.revoked)
        }
    }

    private suspend fun serve(configuration: JsonObject, block: suspend Exchange.() -> Unit) {
        OfflineIdentityProvider.running { provider ->
            OfflineRestServer.withHttp(directory, provider.configuration().mergeIn(configuration)) { client, port ->
                block(Exchange(directory, client, port, provider))
            }
        }
    }

    private suspend fun Exchange.createHistory() {
        val created = send("PUT", RESOURCE, """{"a":[1,2]}""")
        assertEquals(201, created.statusCode(), created.bodyAsString())
        val updated = send("POST", RESOURCE, """{"query":"append json 3 into $DOCUMENT.a"}""", "text/plain")
        assertEquals(200, updated.statusCode(), updated.bodyAsString())
    }

    private companion object {
        const val HOST = "127.0.0.1"
        const val JSON = "application/json"
        const val FORM = "application/x-www-form-urlencoded"
        const val RESOURCE = "/db/res"
        const val DOCUMENT = "jn:doc('db','res')"
        const val APPEND = "append json 9 into $DOCUMENT.a"

        /** Not well-formed; the schema says which operations answer it with 400 and which with 500. */
        const val TRUNCATED = "{"

        /** Bounds a response that never comes. It is a liveness limit, not a latency assertion. */
        const val LIMIT_MS = 10_000L

        @JvmStatic
        fun documentedStatuses(): List<Arguments> = DocumentedOperation.all.flatMap { operation ->
            (operation.statuses - operation.aheadOfTheServer).map { Arguments.of(operation, it) }
        }

        fun form(members: Map<String, String>): String =
            members.entries.joinToString("&") { "${it.key}=${URLEncoder.encode(it.value, StandardCharsets.UTF_8)}" }

        fun query(text: String, vararg members: Pair<String, Any>): String =
            JsonObject().put("query", text).apply { members.forEach { put(it.first, it.second) } }.encode()

        fun parameter(text: String): String = "?" + form(mapOf("query" to text))

        fun routesOf(router: Router): List<String> = router.routes
            .filter { it.path != null && it.methods() != null }
            .flatMap { route -> route.methods().map { "$it ${route.path!!.replace(Regex(":(\\w+)"), "{$1}")}" } }

        fun bodySchema(path: String, type: String): Map<*, *> {
            val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
            val media = DescendantCountRestSupport.objectAt(document, "paths", path, "post", "requestBody", "content", type)
            return DescendantCountRestSupport.resolve(document, media["schema"]!!)
        }

        /** The smallest body the schema of `/logout` describes, every text of it a token. */
        fun logoutBody(): String {
            var tokens = 0
            fun valueOf(schema: Map<*, *>): Any = if (schema["type"] == "string") "token-${++tokens}" else JsonObject().apply {
                for (name in schema["required"] as? List<*> ?: emptyList<Any>()) {
                    put(name as String, valueOf(DescendantCountRestSupport.objectAt(schema, "properties", name)))
                }
            }
            return valueOf((bodySchema("/logout", JSON)["anyOf"] as List<*>).last() as Map<*, *>).toString()
        }

        fun scenarioOf(operation: DocumentedOperation, status: Int): Scenario? = when (status) {
            401 -> plainRequest(operation, null)
            403 -> plainRequest(operation, "")
            else -> SCENARIOS[operation.id]?.get(status)
        }

        /** The operation's request with a body of its first media type, by a user who holds [roles]; null sends no token. */
        fun plainRequest(operation: DocumentedOperation, roles: String?) = Scenario {
            val type = operation.bodyTypes.firstOrNull()
            token = roles?.let { provider.accessToken(it) }
            when (type) {
                null -> send(operation.method.name(), operation.uri("db", "res"))
                "multipart/form-data" -> upload(operation.uri("db", "res"), "file")
                else -> send(operation.method.name(), operation.uri("db", "res"), "{}", type)
            }
        }

        fun scenario(run: suspend Exchange.() -> HttpResponse<Buffer>) = Scenario(run = run)

        /** A database-wide or resource-scoped query whose snapshot names a resource that was replaced since. */
        suspend fun Exchange.staleSnapshot(ask: suspend (String, String?) -> HttpResponse<Buffer>): HttpResponse<Buffer> {
            val snapshot = ask("$DOCUMENT.a[]", null).getHeader("Sirix-Snapshot")!!
            assertEquals(200, send("PUT", RESOURCE, """{"a":[7,8]}""").statusCode())
            return ask("$DOCUMENT.a[]", snapshot)
        }

        suspend fun Exchange.staleToken(): Pair<String, String> {
            val token = entityTag()
            assertEquals(200, send("POST", RESOURCE, query(APPEND), "text/plain").statusCode())
            return "If-Match" to token
        }

        suspend fun Exchange.otherResource(): String {
            assertEquals(201, send("PUT", "/db/other", "[1]").statusCode())
            return "append json 9 into jn:doc('db','other')"
        }

        fun window(text: String, snapshot: String?): String = "?" + form(
            mapOf("query" to text, "startResultSeqIndex" to "0", "endResultSeqIndex" to "0") +
                if (snapshot == null) emptyMap() else mapOf("snapshot" to snapshot))

        fun windowBody(text: String, snapshot: String?): String {
            val body = JsonObject(query(text, "startResultSeqIndex" to 0, "endResultSeqIndex" to 0))
            return (if (snapshot == null) body else body.put("snapshot", snapshot)).encode()
        }

        val ANY_TOKEN = "If-Match" to "\"0000000000000001.1\""

        /** By `operationId` and status. 401 and 403 are the same request for every operation. */
        val SCENARIOS: Map<String, Map<Int, Scenario>> = mapOf(
            "listDatabasesOrQuery" to mapOf(
                200 to scenario { send("GET", "/") },
                400 to scenario { send("GET", "/${parameter("(")}") },
                410 to scenario { staleSnapshot { text, snapshot -> send("GET", "/${window(text, snapshot)}") } },
                428 to scenario { requirePreconditions(); send("GET", "/${parameter(APPEND)}") },
                500 to scenario { removeStorageRoot(); send("GET", "/") },
            ),
            "executeQuery" to mapOf(
                200 to scenario { send("POST", "/", query("1+1")) },
                400 to scenario { send("POST", "/", query("(")) },
                410 to scenario { staleSnapshot { text, snapshot -> send("POST", "/", windowBody(text, snapshot)) } },
                428 to scenario { requirePreconditions(); send("POST", "/", query(APPEND)) },
                500 to scenario { removeStorageRoot(); send("POST", "/", query("")) },
            ),
            "deleteAllDatabases" to mapOf(
                204 to scenario { send("DELETE", "/") },
                400 to scenario { send("DELETE", "/", null, JSON, ANY_TOKEN) },
                428 to scenario { requirePreconditions(); send("DELETE", "/") },
                500 to scenario { removeStorageRoot(); send("DELETE", "/") },
            ),
            "token" to mapOf(
                200 to scenario { send("POST", "/token", """{"username":"view","password":"${OfflineIdentityProvider.PASSWORD}"}""") },
                400 to scenario { send("POST", "/token", TRUNCATED) },
                500 to scenario { send("POST", "/token", """{"username":"view","password":"wrong"}""") },
            ),
            "logout" to mapOf(
                200 to scenario { send("POST", "/logout", logoutBody()) },
                400 to scenario { send("POST", "/logout", TRUNCATED) },
                500 to scenario { send("POST", "/logout", """{"access_token":"${OfflineIdentityProvider.IRREVOCABLE}"}""") },
            ),
            "authorize" to mapOf(
                302 to Scenario(JsonObject().put("oAuthFlowType", "AUTH_CODE")) { send("GET", "/user/authorize") },
                400 to scenario { send("GET", "/user/authorize") },
                // Without an identity provider there is nothing to redirect to.
                500 to Scenario(JsonObject().put("oAuthFlowType", "AUTH_CODE").put("auth.mode", "none")) { send("GET", "/user/authorize") },
            ),
            "health" to mapOf(200 to scenario { send("GET", "/health") }),
            "metrics" to mapOf(200 to scenario { send("GET", "/metrics") }),
            "openapi" to mapOf(200 to scenario { send("GET", "/openapi.yaml") }),
            "listResources" to mapOf(
                200 to scenario { send("GET", "/db") },
                400 to scenario { send("GET", "/%2E%2E%5Cdb") },
                404 to scenario { send("GET", "/absent") },
                500 to scenario { damageDatabase(); send("GET", "/db") },
            ),
            "createDatabase" to mapOf(
                201 to scenario { send("PUT", "/new", "") },
                400 to scenario { send("PUT", "/new", "", JSON, ANY_TOKEN) },
                415 to scenario { send("PUT", "/new", "", "text/csv") },
                500 to scenario { blockStorageRoot(); send("PUT", "/new", "") },
            ),
            "createMultipleResources" to mapOf(
                201 to scenario { upload("/new", "first", "second") },
                400 to scenario { upload("/new") },
                415 to scenario { send("POST", "/new", "[1]") },
                428 to scenario { requirePreconditions(); upload("/db", "res") },
                500 to scenario { blockStorageRoot(); upload("/new", "first") },
            ),
            "deleteDatabase" to mapOf(
                204 to scenario { send("DELETE", "/db") },
                400 to scenario { send("DELETE", "/db?nodeId=1") },
                404 to scenario { send("DELETE", "/absent") },
                428 to scenario { requirePreconditions(); send("DELETE", "/db") },
                500 to scenario { damageDatabase(); send("DELETE", "/db") },
            ),
            "headResource" to mapOf(
                200 to scenario { head("") },
                400 to scenario { head("?nodeId=abc") },
                406 to scenario { send("HEAD", RESOURCE, null, JSON, "Accept" to "application/xml") },
                404 to scenario { head("?nodeId=99999") },
                410 to scenario { pruneFirstRevision(); head("?revision=1") },
                500 to scenario { damageDatabase(); head("") },
            ),
            "getResource" to mapOf(
                200 to scenario { send("GET", RESOURCE) },
                400 to scenario { send("GET", "$RESOURCE?nodeId=abc") },
                406 to scenario { send("GET", RESOURCE, null, JSON, "Accept" to "application/xml") },
                404 to scenario { send("GET", "$RESOURCE?nodeId=99999") },
                409 to scenario { val change = otherResource(); send("GET", RESOURCE + parameter(change), null, JSON, "If-Match" to entityTag()) },
                410 to scenario { staleSnapshot { text, snapshot -> send("GET", RESOURCE + window(text, snapshot)) } },
                412 to scenario { val stale = staleToken(); send("GET", RESOURCE + parameter(APPEND), null, JSON, stale) },
                428 to scenario { requirePreconditions(); send("GET", RESOURCE + parameter(APPEND)) },
                500 to scenario { damageDatabase(); send("GET", RESOURCE) },
            ),
            "createResource" to mapOf(
                200 to scenario { send("PUT", RESOURCE, "[1]") },
                201 to scenario { send("PUT", "/db/new", "[1]") },
                400 to scenario { send("PUT", "/db/new?hashType=unknown", "[1]") },
                415 to scenario { send("PUT", "/db/new", "[1]", "text/csv") },
                412 to scenario { send("PUT", RESOURCE, "[1]", JSON, "If-None-Match" to "*") },
                428 to scenario { requirePreconditions(); send("PUT", RESOURCE, "[1]") },
                500 to scenario { damageDatabase(); send("PUT", "/db/new", "[1]") },
            ),
            "updateOrQueryResource" to mapOf(
                200 to scenario { send("POST", "$RESOURCE?nodeId=1&insert=asFirstChild", """{"b":1}""") },
                400 to scenario { send("POST", "$RESOURCE?nodeId=1&insert=asFirstChild", TRUNCATED) },
                406 to scenario { send("POST", RESOURCE, query("1"), "text/plain", "Accept" to "application/xml") },
                404 to scenario { send("POST", "$RESOURCE?nodeId=99999&insert=asFirstChild", """{"b":1}""") },
                409 to scenario { val change = otherResource(); send("POST", RESOURCE, query(change), "text/plain", "If-Match" to entityTag()) },
                410 to scenario { staleSnapshot { text, snapshot -> send("POST", RESOURCE, windowBody(text, snapshot), "text/plain") } },
                412 to scenario { val stale = staleToken(); send("POST", RESOURCE, query(APPEND), "text/plain", stale) },
                428 to scenario { requirePreconditions(); send("POST", RESOURCE, query(APPEND), "text/plain") },
                415 to scenario { send("POST", "$RESOURCE?nodeId=1&insert=asFirstChild", "<a/>", "application/xml") },
                500 to scenario { damageDatabase(); send("POST", "$RESOURCE?nodeId=1&insert=asFirstChild", "[]") },
            ),
            "deleteResource" to mapOf(
                204 to scenario { send("DELETE", RESOURCE) },
                400 to scenario { send("DELETE", "$RESOURCE?nodeId=abc") },
                404 to scenario { send("DELETE", "/db/absent") },
                412 to scenario { val stale = staleToken(); send("DELETE", RESOURCE, null, JSON, stale) },
                428 to scenario { requirePreconditions(); send("DELETE", RESOURCE) },
                500 to scenario { send("DELETE", "$RESOURCE?nodeId=0") },
            ),
            "revertResource" to mapOf(
                201 to scenario { send("POST", "$RESOURCE/revert", """{"targetRevision":1}""") },
                400 to scenario { send("POST", "$RESOURCE/revert", TRUNCATED) },
                415 to scenario { send("POST", "$RESOURCE/revert", """{"targetRevision":1}""", "text/plain") },
                404 to scenario { send("POST", "/db/absent/revert", """{"targetRevision":1}""") },
                409 to scenario { send("POST", "$RESOURCE/revert", """{"targetRevision":1,"expectedHead":1}""") },
                410 to scenario { pruneFirstRevision(); send("POST", "$RESOURCE/revert", """{"targetRevision":1}""") },
                412 to scenario { val stale = staleToken(); send("POST", "$RESOURCE/revert", """{"targetRevision":1}""", JSON, stale) },
                428 to scenario { requirePreconditions(); send("POST", "$RESOURCE/revert", """{"targetRevision":1}""") },
                500 to scenario { damageDatabase(); send("POST", "$RESOURCE/revert", """{"targetRevision":1}""") },
            ),
            "getHistory" to mapOf(
                200 to scenario { send("GET", "$RESOURCE/history") },
                400 to scenario { send("GET", "$RESOURCE/history?revisions=abc") },
                406 to scenario { send("GET", "$RESOURCE/history", null, JSON, "Accept" to "application/xml") },
                410 to scenario { pruneFirstRevision(); send("GET", "$RESOURCE/history") },
                404 to scenario { send("GET", "/db/absent/history") },
                500 to scenario { damageDatabase(); send("GET", "$RESOURCE/history") },
            ),
            "getDiff" to mapOf(
                200 to scenario { send("GET", "$RESOURCE/diff?first-revision=1&second-revision=2") },
                400 to scenario { send("GET", "$RESOURCE/diff?first-revision=2&second-revision=1") },
                406 to scenario { send("GET", "$RESOURCE/diff?first-revision=1&second-revision=2", null, JSON, "Accept" to "application/xml") },
                410 to scenario { pruneFirstRevision(); send("GET", "$RESOURCE/diff?first-revision=1&second-revision=2") },
                404 to scenario { send("GET", "/db/absent/diff?first-revision=1&second-revision=2") },
                500 to scenario { damageDatabase(); send("GET", "$RESOURCE/diff?first-revision=1&second-revision=2") },
            ),
            "getPathSummary" to mapOf(
                404 to scenario { send("GET", "/db/absent/pathSummary") },
                410 to scenario { pruneFirstRevision(); send("GET", "$RESOURCE/pathSummary?revision=1") },
                406 to scenario { send("GET", "$RESOURCE/pathSummary", null, JSON, "Accept" to "application/xml") },
                500 to scenario { damageDatabase(); send("GET", "$RESOURCE/pathSummary") },
            ),
        )
    }
}
