package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonNodeTrx
import io.sirix.rest.NoneAuth
import io.sirix.rest.OpenApiResponses
import io.sirix.rest.coroutineHandler
import io.sirix.rest.routerFailureHandler
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-202: the DELETE routes confine the database and the resource path parameter before they
 * resolve anything under the storage root. A name the confinement rules reject is a bad request
 * (400) naming that parameter, which is not the 404 a safe name addressing nothing receives, and
 * the storage root keeps every database, resource and revision it had.
 */
@Verifies("REST-202")
@Tag("offline")
class DeletePathConfinementTest {
    @TempDir
    lateinit var location: Path

    /** Names `PathValidation` refuses that survive URI normalization as one path segment. */
    private val unsafeNames = listOf("x..y", "a".repeat(256))

    @Test
    fun anUnsafeDatabaseNameIsRefusedAndDeletesNothing() = runBlocking {
        createResource()
        serve { client, port ->
            for (name in unsafeNames) {
                assertBadRequest(delete(client, port, "/$name"), "database", name)
            }
            // A safe name that addresses nothing is absent, not malformed: the refusals above are
            // the confinement check, not the storage root failing to find a database.
            assertEquals(404, delete(client, port, "/absent").statusCode())
        }
        assertUnchanged()
    }

    @Test
    fun anUnsafeResourceNameIsRefusedAndDeletesNothing() = runBlocking {
        createResource()
        serve { client, port ->
            for (name in unsafeNames) {
                assertBadRequest(delete(client, port, "/db/$name"), "resource", name)
            }
            assertEquals(404, delete(client, port, "/db/absent").statusCode())
        }
        assertUnchanged()
    }

    private fun assertBadRequest(response: HttpResponse<Buffer>, parameter: String, name: String) {
        val what = "$parameter='$name'"
        assertEquals(400, response.statusCode(), "$what: ${response.bodyAsString()}")
        val body = response.bodyAsJsonObject()
        assertNotNull(body, what)
        assertEquals(400, body!!.getInteger("statusCode"), what)
        val message = body.getString("message")
        assertTrue(message.contains("'$parameter'"), "$what: $message")
    }

    private suspend fun delete(client: WebClient, port: Int, path: String): HttpResponse<Buffer> =
        client.delete(port, "localhost", path).send().coAwait()

    /** The database, the resource and its single revision all still exist. */
    private fun assertUnchanged() {
        assertTrue(Databases.existsDatabase(location.resolve("db")))
        Databases.openJsonDatabase(location.resolve("db")).use { database ->
            assertTrue(database.existsResource("res"))
            database.beginResourceSession("res").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber)
            }
        }
    }

    /** Commits one revision of a resource `res` in a database `db` under the storage root. */
    private fun createResource() {
        Databases.createJsonDatabase(DatabaseConfiguration(location.resolve("db")))
        Databases.openJsonDatabase(location.resolve("db")).use { database ->
            database.createResource(ResourceConfiguration.newBuilder("res").build())
            database.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("""[{"a":1}]"""),
                        JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.NO
                    )
                    trx.commit()
                }
            }
        }
    }

    private suspend fun serve(block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        val client = OpenApiResponses.client(vertx)
        try {
            val user = NoneAuth.createUser()
            val scope = CoroutineScope(vertx.dispatcher())
            val router = Router.router(vertx)
            for (path in listOf("/", "/:database", "/:database/:resource")) {
                router.delete(path)
                    .handler { ctx -> ctx.put("user", user); ctx.next() }
                    .coroutineHandler(scope) { DeleteHandler(location).handle(it) }
            }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            try {
                block(client, server.actualPort())
            } finally {
                server.close().coAwait()
            }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }
}
