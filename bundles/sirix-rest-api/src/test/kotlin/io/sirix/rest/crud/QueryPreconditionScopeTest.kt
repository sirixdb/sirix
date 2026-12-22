package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.service.json.serialize.JsonSerializer
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.StringWriter
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-212, query scope, through the server's own routes.
 *
 * A query sent to a resource with `If-Match` (or the legacy request `ETag`) is conditional: the
 * token is checked at resource level against the resource the path names, on the writer the query
 * is admitted on, and such a query may write to no other resource (409 naming it). A query without
 * a precondition may not write to a resource that persists `requirePreconditions` (428), through
 * either query route and whichever way the query reaches it: an updating expression, a mutating
 * function, a replacement or a drop. A refused request leaves every head and every document as it
 * was and leaves no writer behind.
 *
 * The fixture is one database with the JSON resources `a` and `b`, both `[1,2]` at revision 1; the
 * XML case uses a second database with two resources holding `<r><i/></r>`.
 */
@Tag("offline")
@Timeout(300)
class QueryPreconditionScopeTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val HOST = "127.0.0.1"
        private const val DB = "scope"
        private const val XML_DB = "xscope"
        private const val A = "a"
        private const val B = "b"
        private const val DOCUMENT = "[1,2]"

        private fun doc(resource: String) = "jn:doc('$DB','$resource')"

        @JvmStatic
        fun conditionalRoutes(): Stream<Arguments> {
            val cases = ArrayList<Arguments>()
            for (hash in listOf(HashType.NONE, HashType.ROLLING)) {
                for (route in listOf("get", "post")) {
                    for (header in listOf("If-Match", "ETag")) {
                        cases.add(Arguments.of(hash, route, header))
                    }
                }
            }
            return cases.stream()
        }

        /** Every way a query reaches another resource; `%s` is the resource the query must not change. */
        @JvmStatic
        fun mutationsOfAnotherResource(): Stream<Arguments> = Stream.of(
            Arguments.of("an updating expression", "append json 9 into jn:doc('$DB','%s')"),
            Arguments.of("an explicit commit", "sdb:commit(jn:doc('$DB','%s'))"),
            Arguments.of("an index definition", "jn:create-name-index(jn:doc('$DB','%s'), ('x'))"),
            Arguments.of("a replacement", "jn:replace-resource('$DB','%s','[0]')"),
            Arguments.of("a removal", "jn:drop-resource('$DB','%s')")
        )

        @JvmStatic
        fun conditionalMutationsOfAnotherResource(): Stream<Arguments> = mutationsOfAnotherResource().flatMap { mutation ->
            Stream.of(false, true).map { strict -> Arguments.of(mutation.get()[0], mutation.get()[1], strict) }
        }

        @JvmStatic
        fun unconditionalRoutes(): Stream<Arguments> = mutationsOfAnotherResource().flatMap { mutation ->
            Stream.of("addressed", "other-resource", "database-wide")
                .map { route -> Arguments.of(route, mutation.get()[0], mutation.get()[1]) }
        }
    }

    @ParameterizedTest(name = "hashes {0}, {1} with {2}")
    @MethodSource("conditionalRoutes")
    fun aConditionalUpdatingQueryIsAcceptedWithTheCurrentTokenAndRefusedWithAStaleOne(
        hash: HashType, route: String, header: String
    ) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "?hashType=$hash")
            create(client, port, B, "?hashType=$hash")
            val read = tokenOf(A, 1)

            val accepted = query(client, port, route, A, "append json 3 into ${doc(A)}", header, read)
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertNull(accepted.getHeader("ETag"), "REST-205: a query result carries no ETag")
            assertEquals(2, head(A))
            assertEquals("[1,2,3]", content(A))

            // The same token again: the accepted write moved the head past it.
            val stale = query(client, port, route, A, "append json 4 into ${doc(A)}", header, read)
            assertPreconditionFailed(stale, tokenOf(A, 2))
            assertEquals(2, head(A), "the refused query appended no revision")
            assertEquals("[1,2,3]", content(A))

            // REST-211: the refusal names the head to re-read, and that token is accepted.
            val retried = query(client, port, route, A, "append json 4 into ${doc(A)}", header, stale.getHeader("ETag"))
            assertEquals(200, retried.statusCode(), retried.bodyAsString())
            assertEquals("[1,2,3,4]", content(A))
            assertEquals(1, head(B), "the other resource was never written")
        }
    }

    @Test
    fun theTokenIsTheResourceLevelCheckOfTheAddressedResource() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            val append = "append json 3 into ${doc(A)}"

            // A token of another resource: its incarnation id is not this resource's.
            val foreign = query(client, port, "post", A, append, "If-Match", tokenOf(B, 1))
            assertPreconditionFailed(foreign, tokenOf(A, 1))
            assertTrue(foreign.bodyAsJsonObject()!!.getString("message").contains("incarnation"), foreign.bodyAsString())

            // A revision the resource does not have yet.
            assertPreconditionFailed(query(client, port, "post", A, append, "If-Match", tokenOf(A, 2)), tokenOf(A, 1))

            // A weak tag never matches a strong comparison.
            val weak = query(client, port, "post", A, append, "If-Match", "W/" + tokenOf(A, 1))
            assertPreconditionFailed(weak, tokenOf(A, 1))
            assertEquals(1, head(A), "none of the refused queries appended a revision")

            // A malformed token is a malformed request, refused before the query runs.
            val malformed = query(client, port, "post", A, append, "If-Match", "\"not-a-token\"")
            assertEquals(400, malformed.statusCode(), malformed.bodyAsString())
            assertEquals(1, head(A))

            // A list succeeds when one member does; `*` succeeds because the resource exists.
            val listed = query(client, port, "post", A, append, "If-Match", "${tokenOf(B, 1)}, ${tokenOf(A, 1)}")
            assertEquals(200, listed.statusCode(), listed.bodyAsString())
            val any = query(client, port, "post", A, append, "If-Match", "*")
            assertEquals(200, any.statusCode(), any.bodyAsString())
            assertEquals("[1,2,3,3]", content(A))

            // Resource level: any commit since the token fails it, wherever in the document it was.
            foreignCommit(A)
            val anywhere = query(client, port, "post", A, "append json 5 into ${doc(A)}", "If-Match", tokenOf(A, 3))
            assertPreconditionFailed(anywhere, tokenOf(A, 4))
        }
    }

    @ParameterizedTest(name = "{0}, the other resource strict: {2}")
    @MethodSource("conditionalMutationsOfAnotherResource")
    fun aConditionalQueryMayNotChangeAnotherResource(name: String, mutation: String, strict: Boolean) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            if (strict) {
                requirePreconditions(B)
            }
            val refused = query(client, port, "post", A, mutation.format(B), "If-Match", tokenOf(A, 1))
            assertConflict(refused, "resource '$B'", name)
            assertUntouched(client, port)
        }
    }

    @Test
    fun aConditionalQueryThatChangesBothResourcesChangesNeitherInEitherOrder() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            val own = "append json 3 into ${doc(A)}"
            val other = "append json 3 into ${doc(B)}"
            for (query in listOf("($own, $other)", "($other, $own)")) {
                val refused = query(client, port, "post", A, query, "If-Match", tokenOf(A, 1))
                assertConflict(refused, "resource '$B'", query)
                assertUntouched(client, port)
            }
        }
    }

    @Test
    fun aConditionalQueryMayNotCreateOrRemoveResourcesOrDatabases() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            val token = tokenOf(A, 1)

            val created = query(client, port, "post", A, "jn:store('$DB','c','[0]')", "If-Match", token)
            assertConflict(created, "resource 'c'", "a new resource")
            assertFalse(Files.exists(resourcePath("c")), "the refused resource was not created")

            val elsewhere = query(client, port, "post", A, "jn:store('elsewhere','c','[0]')", "If-Match", token)
            assertConflict(elsewhere, "database 'elsewhere'", "a new database")
            assertFalse(Files.exists(directory.resolve("sirix-data").resolve("elsewhere")), "no database was created")

            // The addressed resource itself: replacing or removing it is not a write to its content.
            val replaced = query(client, port, "post", A, "jn:replace-resource('$DB','$A','[0]')", "If-Match", token)
            assertConflict(replaced, "resource '$A'", "replacing the addressed resource")
            val removed = query(client, port, "post", A, "jn:drop-resource('$DB','$A')", "If-Match", token)
            assertConflict(removed, "resource '$A'", "removing the addressed resource")
            val dropped = query(client, port, "post", A, "jn:drop-database('$DB')", "If-Match", token)
            assertConflict(dropped, "database '$DB'", "removing the database")
            assertUntouched(client, port)
        }
    }

    @Test
    fun aConditionalQueryReadsOtherResourcesAndAnswersWithoutEvaluatingTheTokenWhenItWritesNothing() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")

            // Reading another resource is not a mutation of it.
            val copy = "append json (sum(${doc(B)}[]) + 10) into ${doc(A)}"
            val copied = query(client, port, "post", A, copy, "If-Match", tokenOf(A, 1))
            assertEquals(200, copied.statusCode(), copied.bodyAsString())
            assertEquals("[1,2,13]", content(A))
            assertEquals(1, head(B))

            // The token is evaluated on the writer of the first write; a query that writes nothing
            // admits no writer and is answered, whatever the token says.
            val read = query(client, port, "get", A, "sum(${doc(A)}[])", "If-Match", tokenOf(A, 1))
            assertEquals(200, read.statusCode(), read.bodyAsString())
            assertEquals(JsonArray().add(16), read.bodyAsJsonObject()!!.getJsonArray("rest"))
            assertEquals(2, head(A))
        }
    }

    @Test
    fun theTokenIsEvaluatedOnceForARequestThatCommitsTwice() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            // The explicit commit publishes a revision; the updating expression then applies at the end
            // of the query on a second writer, whose head is this request's own commit and past the token.
            val twice = "let \$revision := sdb:commit(${doc(A)}) return append json 3 into ${doc(A)}"
            val accepted = query(client, port, "post", A, twice, "If-Match", tokenOf(A, 1))
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals("[1,2,3]", content(A))
            assertTrue(head(A) >= 3, "the commit and the update each published a revision: ${head(A)}")
        }
    }

    @ParameterizedTest(name = "{1} through the {0} route")
    @MethodSource("unconditionalRoutes")
    fun anUnconditionalQueryMayNotChangeAResourceThatRequiresPreconditions(
        route: String, name: String, mutation: String
    ) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            requirePreconditions(B)
            val query = mutation.format(B)
            val refused = when (route) {
                "addressed" -> query(client, port, "post", B, query, null, null)
                "other-resource" -> query(client, port, "post", A, query, null, null)
                else -> globalQuery(client, port, query)
            }
            assertEquals(428, refused.statusCode(), "$name: ${refused.bodyAsString()}")
            val error = refused.bodyAsJsonObject()!!
            assertEquals(428, error.getInteger("statusCode"), "REST-209 error object")
            assertTrue(error.getString("message").contains("'$B'"), refused.bodyAsString())
            // REST-211: the current token only when the request path names this one resource.
            assertEquals(if (route == "addressed") tokenOf(B, 1) else null, refused.getHeader("ETag"))
            assertUntouched(client, port)
        }
    }

    /** Whichever resource is the strict one: the database is refused as a whole, before any removal. */
    @ParameterizedTest
    @ValueSource(strings = [A, B])
    fun anUnconditionalQueryMayNotRemoveADatabaseHoldingAResourceThatRequiresPreconditions(strict: String) =
        runBlocking {
            OfflineRestServer.withHttp(directory) { client, port ->
                create(client, port, A, "")
                create(client, port, B, "")
                requirePreconditions(strict)
                val refused = globalQuery(client, port, "jn:drop-database('$DB')")
                assertEquals(428, refused.statusCode(), refused.bodyAsString())
                assertTrue(
                    refused.bodyAsJsonObject()!!.getString("message").contains("'$strict'"), refused.bodyAsString()
                )
                assertNull(refused.getHeader("ETag"))
                assertUntouched(client, port)
            }
        }

    @Test
    fun anUnconditionalQueryStillCreatesAndRemovesWhereNoResourceRequiresPreconditions() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            val elsewhere = directory.resolve("sirix-data").resolve("elsewhere")

            val created = globalQuery(client, port, "jn:store('elsewhere','c','[0]')")
            assertEquals(200, created.statusCode(), created.bodyAsString())
            assertTrue(Files.isDirectory(elsewhere), "a new database and its first resource are created")

            val dropped = globalQuery(client, port, "jn:drop-database('$DB')")
            assertEquals(200, dropped.statusCode(), dropped.bodyAsString())
            assertFalse(Files.exists(databasePath()), "a database without a strict resource is removed")
        }
    }

    @Test
    fun aResourceThatRequiresPreconditionsIsReadFreelyAndWrittenWithItsToken() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            create(client, port, B, "")
            requirePreconditions(B)

            val read = query(client, port, "get", A, "sum(${doc(B)}[])", null, null)
            assertEquals(200, read.statusCode(), read.bodyAsString())
            assertEquals(JsonArray().add(3), read.bodyAsJsonObject()!!.getJsonArray("rest"))

            // A resource without the policy is still written without a precondition.
            val free = globalQuery(client, port, "append json 3 into ${doc(A)}")
            assertEquals(200, free.statusCode(), free.bodyAsString())
            assertEquals("[1,2,3]", content(A))

            val conditional = query(client, port, "post", B, "append json 3 into ${doc(B)}", "If-Match", tokenOf(B, 1))
            assertEquals(200, conditional.statusCode(), conditional.bodyAsString())
            assertEquals("[1,2,3]", content(B))
            assertEquals(2, head(B))
        }
    }

    @Test
    fun concurrentConditionalQueriesWithOneTokenAdmitExactlyOne() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, A, "")
            val rounds = 4
            val writers = 8
            for (round in 1..rounds) {
                val token = tokenOf(A, round)
                val responses = coroutineScope {
                    (1..writers).map { writer ->
                        async { query(client, port, "post", A, "append json ${round * 100 + writer} into ${doc(A)}", "If-Match", token) }
                    }.awaitAll()
                }
                val statuses = responses.map { it.statusCode() }.sorted()
                assertEquals(listOf(200) + List(writers - 1) { 412 }, statuses, "round $round")
                // Every loser is told the winner's head, whatever the interleaving.
                responses.filter { it.statusCode() == 412 }.forEach { assertEquals(tokenOf(A, round + 1), it.getHeader("ETag")) }
                assertEquals(round + 1, head(A))
            }
            assertEquals(2 + rounds, content(A).split(",").size, "one element per round")
        }
    }

    @Test
    fun anXmlResourceFollowsTheSameScope() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            for (resource in listOf("xa", "xb")) {
                val created = client.put(port, HOST, "/$XML_DB/$resource").putHeader("content-type", "application/xml")
                    .sendBuffer(Buffer.buffer("<r><i/></r>")).coAwait()
                assertEquals(201, created.statusCode(), created.bodyAsString())
            }
            val own = "insert node <n/> into xn:doc('$XML_DB','xa')/r"
            val other = "insert node <n/> into xn:doc('$XML_DB','xb')/r"
            val read = tokenOf("xa", 1, XML_DB)

            val accepted = xmlQuery(client, port, "xa", own, read)
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(2, xmlHead("xa"))

            val stale = xmlQuery(client, port, "xa", own, read)
            assertPreconditionFailed(stale, tokenOf("xa", 2, XML_DB))
            assertEquals(2, xmlHead("xa"), "the refused query appended no revision")

            val conflicting = xmlQuery(client, port, "xa", other, tokenOf("xa", 2, XML_DB))
            assertConflict(conflicting, "resource 'xb'", "an XQuery update of another resource")
            val both = xmlQuery(client, port, "xa", "($own, $other)", tokenOf("xa", 2, XML_DB))
            assertConflict(both, "resource 'xb'", "an XQuery update of both resources")
            assertEquals(2, xmlHead("xa"), "the update of the addressed resource was not applied either")
            assertEquals(1, xmlHead("xb"))

            ResourceConfiguration.publishRequirePreconditions(resourcePath("xb", XML_DB), true)
            val required = xmlQuery(client, port, "xa", other, null)
            assertEquals(428, required.statusCode(), required.bodyAsString())
            assertNull(required.getHeader("ETag"), "the path names another resource")
            assertEquals(1, xmlHead("xb"))

            val conditional = xmlQuery(client, port, "xb", other, tokenOf("xb", 1, XML_DB))
            assertEquals(200, conditional.statusCode(), conditional.bodyAsString())
            assertEquals(2, xmlHead("xb"))
        }
    }

    private fun assertPreconditionFailed(response: HttpResponse<Buffer>, currentToken: String) {
        assertEquals(412, response.statusCode(), response.bodyAsString())
        assertEquals(412, response.bodyAsJsonObject()!!.getInteger("statusCode"), "REST-209 error object")
        assertEquals(currentToken, response.getHeader("ETag"), "REST-211: the refusal names the current head")
    }

    private fun assertConflict(response: HttpResponse<Buffer>, target: String, what: String) {
        assertEquals(409, response.statusCode(), "$what: ${response.bodyAsString()}")
        val error = response.bodyAsJsonObject()!!
        assertEquals(409, error.getInteger("statusCode"), "REST-209 error object")
        assertTrue(error.getString("message").contains(target), "$what must name $target: ${response.bodyAsString()}")
        assertNull(response.getHeader("ETag"), "REST-211: a refusal about another resource carries no token")
    }

    /**
     * Both resources are at revision 1 with their first content, and neither holds a writer: the
     * next write to each is admitted at once and publishes revision 2.
     */
    private suspend fun assertUntouched(client: WebClient, port: Int) {
        for (resource in listOf(A, B)) {
            assertEquals(1, head(resource), "resource $resource")
            assertEquals(DOCUMENT, content(resource), "resource $resource")
        }
        Databases.openJsonDatabase(databasePath()).use { db ->
            for (resource in listOf(A, B)) {
                db.beginResourceSession(resource).use { session ->
                    session.beginNodeTrx().use { wtx -> assertEquals(2, wtx.revisionNumber, "resource $resource") }
                }
            }
        }
        assertEquals(setOf(A, B), resources(), "no resource was created or removed")
    }

    private suspend fun create(client: WebClient, port: Int, resource: String, parameters: String) {
        val created = client.put(port, HOST, "/$DB/$resource$parameters").putHeader("content-type", "application/json")
            .sendBuffer(Buffer.buffer(DOCUMENT)).coAwait()
        assertEquals(201, created.statusCode(), created.bodyAsString())
    }

    /** A query on the resource-scoped route of [resource]; `null` [header] sends no precondition. */
    private suspend fun query(
        client: WebClient, port: Int, route: String, resource: String, query: String, header: String?, value: String?
    ): HttpResponse<Buffer> {
        val request = if (route == "get") {
            client.get(port, HOST, "/$DB/$resource?query=${URLEncoder.encode(query, Charsets.UTF_8)}")
        } else {
            client.post(port, HOST, "/$DB/$resource").putHeader("content-type", "text/plain")
        }
        request.putHeader("accept", "application/json")
        if (header != null) {
            request.putHeader(header, value)
        }
        return if (route == "get") {
            request.send().coAwait()
        } else {
            request.sendBuffer(Buffer.buffer(JsonObject().put("query", query).encode())).coAwait()
        }
    }

    /** An XQuery sent to the XML resource [resource]; a `null` [token] sends no precondition. */
    private suspend fun xmlQuery(
        client: WebClient, port: Int, resource: String, query: String, token: String?
    ): HttpResponse<Buffer> {
        val request = client.post(port, HOST, "/$XML_DB/$resource").putHeader("accept", "application/xml")
        if (token != null) {
            request.putHeader("If-Match", token)
        }
        return request.sendBuffer(Buffer.buffer(JsonObject().put("query", query).encode())).coAwait()
    }

    private fun xmlHead(resource: String): Int =
        Databases.openXmlDatabase(directory.resolve("sirix-data").resolve(XML_DB)).use { db ->
            db.beginResourceSession(resource).use { it.mostRecentRevisionNumber }
        }

    private suspend fun globalQuery(client: WebClient, port: Int, query: String): HttpResponse<Buffer> =
        client.post(port, HOST, "/").putHeader("content-type", "application/json").putHeader("accept", "application/json")
            .sendBuffer(Buffer.buffer(JsonObject().put("query", query).encode())).coAwait()

    private fun databasePath(): Path = directory.resolve("sirix-data").resolve(DB)

    private fun resourcePath(resource: String, database: String = DB): Path =
        directory.resolve("sirix-data").resolve(database).resolve("resources").resolve(resource)

    private fun resources(): Set<String> = Databases.openJsonDatabase(databasePath()).use { db ->
        db.listResources().map { it.fileName.toString() }.toSet()
    }

    private fun requirePreconditions(resource: String) {
        ResourceConfiguration.publishRequirePreconditions(resourcePath(resource), true)
    }

    private fun head(resource: String): Int = Databases.openJsonDatabase(databasePath()).use { db ->
        db.beginResourceSession(resource).use { it.mostRecentRevisionNumber }
    }

    private fun content(resource: String): String = Databases.openJsonDatabase(databasePath()).use { db ->
        db.beginResourceSession(resource).use { session ->
            val out = StringWriter()
            JsonSerializer.newBuilder(session, out).build().call()
            out.toString()
        }
    }

    /** Another writer commits a change to [resource]. */
    private fun foreignCommit(resource: String) {
        Databases.openJsonDatabase(databasePath()).use { db ->
            db.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { wtx ->
                    wtx.moveToDocumentRoot()
                    wtx.moveToFirstChild()
                    wtx.insertNumberValueAsFirstChild(0)
                    wtx.commit()
                }
            }
        }
    }

    private fun tokenOf(resource: String, revision: Int, database: String = DB): String {
        val incarnationId = ResourceConfiguration.deserialize(resourcePath(resource, database)).incarnationId
        return "\"${ResourceConfiguration.formatIncarnationId(incarnationId)}.$revision\""
    }
}
