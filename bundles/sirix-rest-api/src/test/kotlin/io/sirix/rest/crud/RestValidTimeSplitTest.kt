package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.rest.OpenApiResponses
import io.sirix.rest.coroutineHandler
import io.sirix.rest.routerFailureHandler
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authentication.Credentials
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import java.io.StringWriter
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/**
 * `POST /{database}/{resource}/valid-time/split` (VTP-602) through the server's own routes.
 * `'Jan'` stands for the first instant of that month in 2026, UTC, in every body and record here.
 */
@Tag("offline")
@Timeout(300)
class RestValidTimeSplitTest {
    @TempDir
    lateinit var directory: Path

    private val location get() = directory.resolve("sirix-data")

    @BeforeEach
    fun createDatabase() {
        Files.createDirectories(location)
        Databases.createJsonDatabase(DatabaseConfiguration(location.resolve(DB)))
        create(RESOURCE, true)
    }

    @Test
    @Verifies("VTP-602")
    @Verifies("VTP-305")
    fun anUpdateAnswersWithTheMappingAndTheTokenOfItsRevision() = runBlocking {
        serve { client, port ->
            val response = split(client, port, UPDATE)
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(
                text(
                    "{'operation':'update','baseRevision':1,'revision':2,'committed':true,'selected':1,'affected':1," +
                        "'created':2,'deleted':0,'records':[{'nodeKey':2,'from':'Jan','to':'Jul'," +
                        "'portion':{'from':'Mar','to':'Jun'},'pieces':[" +
                        "{'role':'leading','nodeKey':12,'from':'Jan','to':'Mar'}," +
                        "{'role':'changed','nodeKey':2,'from':'Mar','to':'Jun'}," +
                        "{'role':'trailing','nodeKey':17,'from':'Jun','to':'Jul'}]}]}"
                ), response.bodyAsString()
            )
            assertEquals(token(2), response.getHeader("ETag"))
        }
        assertStored(2, R1_IN_THREE + "," + R2)
        withSession { session ->
            session.beginNodeReadOnlyTrx(2).use { assertEquals("late report of a move", it.commitCredentials.message) }
        }
    }

    @Test
    @Verifies("VTP-602")
    fun aDeleteOfSeveralRecordsIsOneRevision() = runBlocking {
        serve { client, port ->
            val response = split(client, port, "{'operation':'delete','nodeKeys':[7,2],'from':'Mar','to':null}")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(2, response.bodyAsJsonObject()!!.getInteger("affected"))
        }
        assertStored(2, row("r1", "Jan", "Mar", "Berlin"))
    }

    @Test
    @Verifies("VTP-602")
    fun nothingAffectedAnswersWithTheTokenOfTheHead() = runBlocking {
        serve { client, port ->
            val response = split(client, port, "{'operation':'delete','nodeKeys':[2],'from':'Jul','to':null}")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            val mapping = response.bodyAsJsonObject()!!
            assertEquals(false, mapping.getBoolean("committed"))
            assertEquals(1, mapping.getInteger("revision"))
            assertEquals(token(1), response.getHeader("ETag"))
        }
        assertUnchanged()
    }

    /** A tree of doubles would round these. */
    @ParameterizedTest
    @ValueSource(strings = ["12345678901234567890", "0.1234567890123456789", "1.50", "'\\u00e4 \\\\ \\\" }]'", "[{'a':[1]},null]"])
    @Verifies("VTP-602")
    fun aValueOfThePatchIsStoredExactly(value: String) = runBlocking {
        serve { client, port ->
            val body = "{'patch' : [ {'op':'add','path':'/v','value': $value } ] ,'operation':'update'," +
                "'nodeKeys':[2],'from':null,'to':null}"
            assertEquals(200, split(client, port, body).statusCode())
        }
        assertStored(2, row("r1", "Jan", "Jul", "Berlin").dropLast(1) + ",'v':" + value.replace("\\u00e4", "\u00e4") + "}," + R2)
    }

    /** Longer than any buffer a parser reads a body with, and not one character per code point. */
    @Test
    @Verifies("VTP-602")
    fun aLongValueOfThePatchIsStoredExactly() = runBlocking {
        val note = "\uD83D\uDE80 to the moon, ".repeat(5_000)
        serve { client, port ->
            val body = "{'commitMessage':'$note','operation':'update','nodeKeys':[2],'from':null,'to':null," +
                "'patch':[{'op':'replace','path':'/city','value':'$note'}]}"
            assertEquals(200, split(client, port, body).statusCode())
        }
        assertStored(2, row("r1", "Jan", "Jul", note) + "," + R2)
    }

    @ParameterizedTest
    @CsvSource(
        delimiter = '|', quoteCharacter = '`', value = [
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar'} | to is required",
            "400 | {'operation':'delete','nodeKeys':[2],'to':'Mar'} | from is required",
            "400 | {'operation':'delete','from':'Mar','to':'Jun'} | nodeKeys is required",
            "400 | {'nodeKeys':[2],'from':'Mar','to':'Jun'} | operation",
            "400 | {'operation':'merge','nodeKeys':[2],'from':'Mar','to':'Jun'} | operation",
            "400 | {'operation':'delete','nodeKeys':[],'from':'Mar','to':'Jun'} | nodeKeys",
            "400 | {'operation':'delete','nodeKeys':2,'from':'Mar','to':'Jun'} | nodeKeys",
            "400 | {'operation':'delete','nodeKeys':[2.0],'from':'Mar','to':'Jun'} | nodeKeys",
            "400 | {'operation':'delete','nodeKeys':['2'],'from':'Mar','to':'Jun'} | nodeKeys",
            "400 | {'operation':'delete','nodeKeys':[9223372036854775808],'from':'Mar','to':'Jun'} | JSON",
            "400 | {'operation':'delete','nodeKeys':[2],'from':1,'to':'Jun'} | from must be a string or null",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[]} | patch",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun'} | patch is required",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':null} | VTP0006",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':'[]'} | the patch is not an array",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Jun','commitMessage':1} | commitMessage",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Jun','message':'m'} | message",
            "400 | {'operation':'delete','nodeKeys':[2],'nodeKeys':[7],'from':'Mar','to':'Jun'} | more than once",
            "400 | [] | object",
            "400 | {'operation':'delete' | JSON",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Jun'} {} | goes on",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'Mar','to':'Mar'} | VTP0001",
            "400 | {'operation':'delete','nodeKeys':[2],'from':'soon','to':'Mar'} | VTP0002",
            "400 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[{'op':'remove','path':'/validTo'}]} | VTP0006",
            "404 | {'operation':'delete','nodeKeys':[2,99,98],'from':'Mar','to':'Jun'} | 98",
            "404 | {'operation':'delete','nodeKeys':[-1],'from':'Mar','to':'Jun'} | -1",
            "422 | {'operation':'delete','nodeKeys':[1],'from':'Mar','to':'Jun'} | VTP0004",
            "422 | {'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun','patch':[{'op':'remove','path':'/zip'}]} | VTP0007"
        ]
    )
    @Verifies("VTP-102")
    @Verifies("VTP-602")
    @Verifies("VTP-603")
    fun aRefusalHasItsStatusAndChangesNothing(status: Int, body: String, named: String) = runBlocking {
        serve { client, port -> assertRefused(split(client, port, body), status, named) }
        assertUnchanged()
    }

    @Test
    @Verifies("VTP-603")
    fun aStoredBoundThatIsNoInstantIsUnprocessable() = runBlocking {
        change { wtx -> wtx.moveTo(5); wtx.setStringValue("soon") }
        serve { client, port -> assertRefused(split(client, port, UPDATE), 422, "VTP0003") }
    }

    @Test
    @Verifies("VTP-603")
    fun aResourceWithoutValidTimeIsUnprocessable() = runBlocking {
        create("plain", false)
        serve { client, port ->
            assertRefused(split(client, port, UPDATE, resource = "plain"), 422, "VTP0005")
            assertRefused(split(client, port, UPDATE, resource = "nothing"), 404, "Resource not found")
        }
    }

    /** One token covers all named records, and none that was not named. */
    @Test
    @Verifies("VTP-602")
    @Verifies("VTP-402")
    fun aTokenIsCheckedForEveryNamedRecord() = runBlocking {
        val both = "{'operation':'delete','nodeKeys':[2,7],'from':'Mar','to':'Jun'}"
        change { wtx -> wtx.moveTo(11); wtx.setStringValue("Bonn") }
        serve { client, port ->
            val stale = split(client, port, both, token(1))
            assertRefused(stale, 412, "")
            assertEquals(token(2), stale.getHeader("ETag"))
            assertRefused(split(client, port, both.replace("7", "99"), token(2)), 412, "")
            assertRefused(split(client, port, both, "no token"), 400, "")
            assertStored(2, R1 + "," + R2.replace("Berlin", "Bonn"))

            val accepted = split(client, port, UPDATE, token(1))
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(token(3), accepted.getHeader("ETag"))
        }
        assertStored(3, R1_IN_THREE + "," + R2.replace("Berlin", "Bonn"))
    }

    @Test
    @Verifies("VTP-602")
    fun aResourceThatRequiresAPreconditionRefusesASplitWithoutOne() = runBlocking {
        create("strict", true, strict = true)
        serve { client, port ->
            val refused = split(client, port, UPDATE, resource = "strict")
            assertRefused(refused, 428, "")
            val head = refused.getHeader("ETag")
            assertEquals(200, split(client, port, UPDATE, head, "strict").statusCode())
        }
    }

    @Test
    @Verifies("VTP-602")
    fun oneCallCanNameManyRecords() = runBlocking {
        val records = List(40) { row("n$it", "Jan", "Jul", "Berlin") }
        Databases.openJsonDatabase(location.resolve(DB)).use { it.removeResource(RESOURCE) }
        create(RESOURCE, true, records = records)
        val keys = records.indices.joinToString(",") { "${2 + 5 * it}" }
        serve { client, port ->
            val response = split(client, port, "{'operation':'delete','nodeKeys':[$keys],'from':'Mar','to':null}")
            assertEquals(40, response.bodyAsJsonObject()!!.getInteger("affected"))
        }
        assertStored(2, records.joinToString(",") { it.replace("'Jul'", "'Mar'") })
    }

    @ParameterizedTest
    @CsvSource("$DB/x..y,resource", "x..y/$RESOURCE,database")
    @Verifies("VTP-602")
    fun aNameThatCouldLeaveTheStoreIsRefused(path: String, parameter: String) = runBlocking {
        serve { client, port -> assertRefused(post(client, port, path, UPDATE), 400, "'$parameter'") }
        assertUnchanged()
    }

    /** The provider answers over the network, so later. */
    @Test
    @Verifies("VTP-602")
    @Verifies("VTP-603")
    fun aCallerWhoCannotBeCheckedChangesNothing() = runBlocking {
        val unreachable = Future.failedFuture<User>("the provider is gone")
        serveAs(unreachable, Future.succeededFuture()) { client, port ->
            assertEquals(401, split(client, port, UPDATE).statusCode())
        }
        val clerk = Future.succeededFuture(userWith("modify"))
        serveAs(clerk, Future.failedFuture("the provider is gone")) { client, port ->
            assertEquals(500, split(client, port, UPDATE).statusCode())
            // Nor does the caller learn that the request itself is wrong.
            assertEquals(500, post(client, port, "x..y/$RESOURCE", UPDATE).statusCode())
        }
        assertUnchanged()
        serveAs(clerk, Future.succeededFuture()) { client, port ->
            assertEquals(200, split(client, port, UPDATE).statusCode())
        }
    }

    /** What stays open would keep the database from being replaced or removed. */
    @Test
    @Verifies("VTP-602")
    fun neitherASplitNorARefusalLeavesTheDatabaseOpen() = runBlocking {
        val path = location.resolve(DB).toRealPath()
        serve { client, port ->
            assertEquals(200, split(client, port, UPDATE).statusCode())
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty())
            assertRefused(split(client, port, UPDATE.replace("/city", "/zip")), 422, "VTP0007")
            assertTrue(DatabasesInternals.getOpenDatabases()[path].isNullOrEmpty())
        }
    }

    /** An update needs the role of a node update, a delete that of a node delete, whatever else the body says. */
    @ParameterizedTest
    @CsvSource("modify,200,403", "delete,403,200", "view,403,403", "split-modify,200,403", "split-delete,403,200")
    @Verifies("VTP-602")
    fun theOperationDecidesTheRole(role: String, update: Int, delete: Int) = runBlocking {
        serveAs(userWith(role)) { client, port ->
            assertEquals(update, split(client, port, UPDATE).statusCode())
            val removal = "{'nodeKeys':[7],'from':null,'to':null,'operation':'delete'}"
            assertEquals(delete, split(client, port, removal).statusCode())
        }
    }

    /** Whoever may not update learns nothing about a body that is no delete, not even that it is broken. */
    @ParameterizedTest
    @ValueSource(strings = ["", "7", "[{'operation':'delete'}]", "{'operation':['delete']}", "{'operation'", "{'nodeKeys':[2]}"])
    @Verifies("VTP-602")
    fun aBodyThatAsksForNoDeleteNeedsTheRoleOfAnUpdate(body: String) = runBlocking {
        for ((role, status) in listOf("modify" to 400, "delete" to 403)) {
            serveAs(userWith(role)) { client, port -> assertEquals(status, split(client, port, body).statusCode()) }
        }
        assertUnchanged()
    }

    private fun userWith(role: String): User {
        val accessToken = JsonObject().put("sub", UUID(0, 1).toString()).put("preferred_username", "clerk")
        val user = User.create(JsonObject(), JsonObject().put("accessToken", accessToken))
        user.authorizations().put("test", RoleBasedAuthorization.create(role))
        return user
    }

    @Test
    @Verifies("VTP-602")
    fun anXmlResourceHasNoValidTimeYet() = runBlocking {
        Databases.createXmlDatabase(DatabaseConfiguration(location.resolve("xml")))
        serve { client, port ->
            assertRefused(post(client, port, "xml/doc", UPDATE), 422, "VTP0005")
        }
    }

    private fun assertRefused(response: HttpResponse<Buffer>, status: Int, named: String) {
        assertEquals(status, response.statusCode(), response.bodyAsString())
        val error = response.bodyAsJsonObject()!!
        assertEquals(status, error.getInteger("statusCode"))
        assertTrue(error.getString("message").contains(named), error.encode())
    }

    private suspend fun split(
        client: WebClient, port: Int, body: String, ifMatch: String? = null, resource: String = RESOURCE
    ): HttpResponse<Buffer> = post(client, port, "$DB/$resource", body, ifMatch)

    private suspend fun post(
        client: WebClient, port: Int, path: String, body: String, ifMatch: String? = null
    ): HttpResponse<Buffer> {
        val request = client.post(port, HOST, "/$path/valid-time/split").putHeader("Content-Type", "application/json")
            .putHeader("Authorization", "Bearer synthetic-test-token")
        if (ifMatch != null) request.putHeader("If-Match", ifMatch)
        return request.sendBuffer(Buffer.buffer(text(body))).coAwait()
    }

    private suspend fun serve(block: suspend (WebClient, Int) -> Unit) = OfflineRestServer.withHttp(directory, block)

    private suspend fun serveAs(user: User, block: suspend (WebClient, Int) -> Unit) =
        serveAs(Future.succeededFuture(user), Future.succeededFuture(), block)

    /** The handler with a provider of its own: the offline server knows only a user who may do everything. */
    private suspend fun serveAs(user: Future<User>, roles: Future<Void>, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        val keycloak = Mockito.mock(OAuth2Auth::class.java)
        Mockito.`when`(keycloak.authenticate(Mockito.any(Credentials::class.java)))
            .thenAnswer { vertx.timer(1).transform { user } }
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        Mockito.`when`(authz.getAuthorizations(Mockito.any(User::class.java)))
            .thenAnswer { vertx.timer(1).transform { roles } }
        val client = OpenApiResponses.client(vertx)
        try {
            val router = Router.router(vertx)
            router.post("/:database/:resource/valid-time/split").handler(BodyHandler.create())
                .coroutineHandler(CoroutineScope(vertx.dispatcher())) { ValidTimeSplitHandler(location, keycloak, authz).handle(it) }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            try { block(client, server.actualPort()) } finally { server.close().coAwait() }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }

    private fun create(resource: String, validTime: Boolean, strict: Boolean = false, records: List<String> = listOf(R1, R2)) =
        Databases.openJsonDatabase(location.resolve(DB)).use { database ->
            val configuration = ResourceConfiguration.newBuilder(resource).requirePreconditions(strict)
            if (validTime) configuration.validTimePaths("validFrom", "validTo")
            database.createResource(configuration.build())
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use {
                    it.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text(records.joinToString(",", "[", "]"))))
                }
            }
        }

    private fun change(block: (JsonNodeTrx) -> Unit) = withSession { session ->
        session.beginNodeTrx().use { wtx ->
            block(wtx)
            wtx.commit()
        }
    }

    private fun assertUnchanged() = assertStored(1, "$R1,$R2")

    private fun assertStored(head: Int, records: String) = withSession { session ->
        assertEquals(head, session.mostRecentRevisionNumber)
        val stored = StringWriter()
        JsonSerializer.newBuilder(session, stored, head).build().call()
        assertEquals(text("[$records]"), stored.toString())
    }

    private fun token(revision: Int): String {
        var token = ""
        withSession { token = ConditionalToken.entityTag(it.resourceConfig, revision) }
        return token
    }

    private fun withSession(block: (JsonResourceSession) -> Unit) =
        Databases.openJsonDatabase(location.resolve(DB)).use { database ->
            database.beginResourceSession(RESOURCE).use(block)
        }

    companion object {
        private const val HOST = "127.0.0.1"
        private const val DB = "split"
        private const val RESOURCE = "customers"
        private val R1 = row("r1", "Jan", "Jul", "Berlin")
        private val R2 = row("r2", "May", "Jul", "Berlin")
        private val R1_IN_THREE = row("r1", "Jan", "Mar", "Berlin") + "," + row("r1", "Mar", "Jun", "Munich") + "," +
            row("r1", "Jun", "Jul", "Berlin")
        private const val UPDATE = "{'operation':'update','nodeKeys':[2],'from':'Mar','to':'Jun'," +
            "'patch':[{'op':'replace','path':'/city','value':'Munich'}],'commitMessage':'late report of a move'}"

        private fun row(id: String, from: String, to: String, city: String) =
            "{'id':'$id','validFrom':'$from','validTo':'$to','city':'$city'}"

        /** Double quotes for single ones, and the instants for the names of the months. */
        private fun text(shorthand: String): String {
            var text = shorthand
            for ((month, number) in listOf("Jan" to 1, "Mar" to 3, "May" to 5, "Jun" to 6, "Jul" to 7)) {
                text = text.replace("'$month'", "'2026-0$number-01T00:00:00Z'")
            }
            return text.replace('\'', '"')
        }
    }
}
