package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeReadOnlyTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import kotlinx.coroutines.launch
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.coroutines.suspendCoroutine
import org.junit.jupiter.api.Assertions.assertFalse
import org.mockito.Mockito
import org.mockito.AdditionalAnswers
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import io.sirix.api.ResourceReplacement

/**
 * REST-217 (spec/REST-api.md#rest-217--resource-create-or-replace-preconditions) and TXN-405: PUT
 * stays create-or-replace, `If-None-Match: *` makes it create-only and an `If-Match` on an absent
 * resource is refused, each answered 412 without effect; the replacement itself is atomic, so a
 * failed write leaves the resource it would have replaced complete.
 *
 * Preconditions are built from request headers here, as the route builds them, so the parsing and
 * the decision are checked together. The token a supplied `If-Match` states is decided on the
 * resource's own writer and is covered over the routes by [PutConditionalReplaceTest]; what that
 * token still requires when the replacement is published is decided here, where a commit can be
 * placed inside the staged import.
 */
@Tag("offline")
class CreateOrReplacePreconditionTest {
    @TempDir
    lateinit var directory: Path

    /** The write boundary preserves a suspended writer's result on both create and replace. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aSuspendedWriterReturnsItsResult(replace: Boolean) {
        withDatabase { database ->
            val name = if (replace) "doc" else "fresh"
            val result = AbstractCreateHandler.createAndWriteResource(
                database, ::config, name, userWith("create|modify|delete"), "auth"
            ) { target ->
                suspendCoroutine<Unit> { pending -> launch { pending.resume(Unit) } }
                writeValue(database, target, 9)
                "written"
            }
            assertEquals("written", result)
            assertEquals(9, value(database, name))
            assertEquals(1, revisions(database, name))
        }
    }

    /** TXN-405: suspension must not turn a failed write into a successful publication. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aSuspendedWriterFailureKeepsThePreviousState(replace: Boolean) {
        withDatabase { database ->
            val name = if (replace) "doc" else "fresh"
            val failure = IllegalArgumentException("invalid streamed body")
            val refused = assertThrows(IllegalArgumentException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, name, userWith("create|modify|delete"), "auth"
                ) { target ->
                    writeValue(database, target, 9)
                    suspendCoroutine<Unit> { pending -> launch { pending.resumeWithException(failure) } }
                }
            }
            assertSame(failure, refused)
            assertEquals(setOf("doc"), resources(database))
            assertEquals(2, value(database, "doc"))
            assertEquals(2, revisions(database, "doc"))
        }
    }

    /** TXN-405: completing or abandoning a replacement releases its hold for another caller. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aReplacementReleasesItsHoldAfterSuccessOrFailure(failed: Boolean) {
        withDatabase { database ->
            val captured = AtomicReference<ResourceReplacement>()
            val boundary = Mockito.mock(Database::class.java, AdditionalAnswers.delegatesTo<Database<*>>(database))
            Mockito.doAnswer {
                database.beginResourceReplacement("doc").also { captured.set(it) }
            }.`when`(boundary).beginResourceReplacement("doc")
            val operation = {
                AbstractCreateHandler.createAndWriteResource(
                    boundary, ::config, "doc", userWith("create|modify|delete"), "auth"
                ) { target ->
                    writeValue(database, target, 9)
                    if (failed) throw IllegalArgumentException("invalid body")
                }
            }
            try {
                if (failed) assertThrows(IllegalArgumentException::class.java) { operation() } else operation()
                CompletableFuture.supplyAsync {
                    database.beginResourceReplacement("doc").use { true }
                }.get(10, TimeUnit.SECONDS)
                assertEquals(if (failed) 2 else 9, value(database, "doc"))
            } finally {
                // Release the captured public handle even when an assertion fails.
                captured.get()?.close()
            }
        }
    }

    /** `If-None-Match: *` on an existing resource: 412, and the resource keeps its history. */
    @Test
    fun createOnlyIsRefusedOnAnExistingResource() {
        withDatabase { database ->
            val refused = assertThrows(HttpException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, "doc", userWith("create|modify|delete"), "auth",
                    preconditions(ifNoneMatch = "*")
                ) { _ -> }
            }
            assertEquals(412, refused.statusCode)
            assertEquals(setOf("doc"), resources(database))
            assertEquals(2, revisions(database, "doc"))
            assertEquals(2, value(database, "doc"))
        }
    }

    /** `If-None-Match: *` on a free name creates the resource and reports a creation. */
    @Test
    fun createOnlyCreatesAFreeName() {
        withDatabase { database ->
            val outcomes = mutableListOf<Boolean>()
            AbstractCreateHandler.createAndWriteResource(
                database, ::config, "fresh", userWith("create"), "auth",
                preconditions(ifNoneMatch = "*"), outcomes::add
            ) { target -> writeValue(database, target, 7) }
            assertEquals(listOf(true), outcomes, "a creation must be reported as one (201)")
            assertEquals(setOf("doc", "fresh"), resources(database))
            assertEquals(7, value(database, "fresh"))
        }
    }

    /** `If-Match: *` on an absent resource: 412, and nothing is created. */
    @Test
    fun replaceOnlyIsRefusedOnAnAbsentResource() {
        withDatabase { database ->
            val refused = assertThrows(HttpException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, "missing", userWith("create|modify|delete"), "auth",
                    preconditions(ifMatch = "*")
                ) { _ -> }
            }
            assertEquals(412, refused.statusCode)
            assertEquals(setOf("doc"), resources(database))
        }
    }

    /** `If-Match: *` on an existing resource replaces it with a fresh history, reported as 200. */
    @Test
    fun replaceOnlyPublishesANewHistory() {
        withDatabase { database ->
            val outcomes = mutableListOf<Boolean>()
            AbstractCreateHandler.createAndWriteResource(
                database, ::config, "doc", userWith("create|modify|delete"), "auth",
                preconditions(ifMatch = "*"), outcomes::add
            ) { target -> writeValue(database, target, 9) }
            assertEquals(listOf(false), outcomes, "a replacement must be reported as one (200)")
            assertEquals(setOf("doc"), resources(database))
            assertEquals(1, revisions(database, "doc"), "the replaced history is discarded")
            assertEquals(9, value(database, "doc"))
        }
    }

    /** A failed replacement leaves the resource it would have replaced complete (TXN-405). */
    @Test
    fun aFailedReplacementKeepsTheReplacedResource() {
        withDatabase { database ->
            val failure = assertThrows(IllegalArgumentException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, "doc", userWith("create|modify|delete"), "auth"
                ) { target ->
                    writeValue(database, target, 42)
                    throw IllegalArgumentException("invalid body")
                }
            }
            assertEquals("invalid body", failure.message)
            assertEquals(setOf("doc"), resources(database), "no staging resource may be left behind")
            assertEquals(2, revisions(database, "doc"), "the replaced resource keeps its history")
            assertEquals(2, value(database, "doc"), "the replaced resource keeps its content")
        }
    }

    /**
     * REST-217: with no commit in between, the current token publishes the replacement, reported as
     * a replacement (200).
     */
    @Test
    fun aMatchingTokenPublishesTheReplacement() {
        withDatabase { database ->
            val outcomes = mutableListOf<Boolean>()
            AbstractCreateHandler.createAndWriteResource(
                database, ::config, "doc", userWith("create|modify|delete"), "auth",
                preconditions(ifMatch = tokenOf(database, "doc")), outcomes::add
            ) { target -> writeValue(database, target, 9) }
            assertEquals(listOf(false), outcomes, "a replacement must be reported as one (200)")
            assertEquals(setOf("doc"), resources(database))
            assertEquals(1, revisions(database, "doc"), "the replaced history is discarded")
            assertEquals(9, value(database, "doc"))
        }
    }

    /**
     * REST-217: the hold orders operations on the name, not writers inside the resource, so a commit
     * can land on the replaced resource while the body is imported. The publish requires the state
     * the token was decided against, so that commit is answered 412 with the head's current token
     * and survives, instead of being discarded by the replacement (TXN-405).
     */
    @Test
    fun aCommitDuringTheStagedImportIsRefusedByThePublish() {
        withDatabase { database ->
            val refused = assertThrows(PreconditionFailureException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, "doc", userWith("create|modify|delete"), "auth",
                    preconditions(ifMatch = tokenOf(database, "doc"))
                ) { target ->
                    commitValue(database, "doc", 5)
                    writeValue(database, target, 9)
                }
            }
            assertEquals(412, refused.statusCode)
            assertEquals(tokenOf(database, "doc"), refused.currentEntityTag, "the refusal names the head to re-read")
            assertEquals(setOf("doc"), resources(database), "no staging resource may be left behind")
            assertEquals(3, revisions(database, "doc"), "the commit the publish refused to discard survives")
            assertEquals(5, value(database, "doc"), "the replaced resource keeps the committed content")
        }
    }

    /**
     * REST-217: `If-Match: *` asks whether the target exists, which the hold already established, so
     * the check opens nothing on the resource. Admitting a writer to decide it would wait for
     * another writer of the resource and then answer 500, and would refuse a resource that the same
     * request without the header replaces.
     */
    @Test
    fun aWildcardPreconditionOpensNoSessionOnTheReplacedResource() {
        withDatabase { database ->
            val boundary = Mockito.mock(Database::class.java, AdditionalAnswers.delegatesTo<Database<*>>(database))
            AbstractCreateHandler.createAndWriteResource(
                boundary, ::config, "doc", userWith("create|modify|delete"), "auth",
                preconditions(ifMatch = "*")
            ) { target -> writeValue(database, target, 9) }
            Mockito.verify(boundary, Mockito.never()).beginResourceSession("doc")
            assertEquals(1, revisions(database, "doc"))
            assertEquals(9, value(database, "doc"))
        }
    }

    /**
     * Authorization decides before the precondition: a caller who may not replace the resource is
     * answered 403 even when `If-None-Match: *` would also have failed, so a 412 never reveals a
     * resource the caller may not touch (REST-217).
     */
    @Test
    fun authorizationIsCheckedBeforeThePrecondition() {
        withDatabase { database ->
            val refused = assertThrows(HttpException::class.java) {
                AbstractCreateHandler.createAndWriteResource(
                    database, ::config, "doc", userWith("create"), "auth",
                    preconditions(ifNoneMatch = "*")
                ) { _ -> }
            }
            assertEquals(403, refused.statusCode, "the missing role decides, not the precondition")
            assertEquals(setOf("doc"), resources(database))
            assertEquals(2, revisions(database, "doc"))
            assertEquals(2, value(database, "doc"))
        }
    }

    /**
     * `If-None-Match` carries no meaning beyond `*` on this route, and `If-Match` is the token of
     * REST-204: a value outside that grammar is a client error (400) rather than a comparison.
     */
    @Test
    fun onlyAWildcardOrATokenIsAccepted() {
        // A well-formed token is accepted here and decided later, on the resource's own writer.
        CreatePreconditions.of(contextWith(null, "\"0123456789abcdef.3\""))
        CreatePreconditions.of(contextWith("*", "*"))
        assertThrows(IllegalArgumentException::class.java) { CreatePreconditions.of(contextWith("\"etag\"", null)) }
        assertThrows(IllegalArgumentException::class.java) { CreatePreconditions.of(contextWith("W/\"*\"", null)) }
        // The retired node-hash form has no separator, so it is no token (REST-204).
        assertThrows(IllegalArgumentException::class.java) {
            CreatePreconditions.of(contextWith(null, "\"6253518718\""))
        }
    }

    /** The legacy request `ETag` header is not a precondition on this route (REST-217). */
    @Test
    fun theLegacyETagHeaderIsNotReadOnCreation() {
        val request = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(request.getHeader("If-None-Match")).thenReturn(null)
        Mockito.`when`(request.getHeader(HttpHeaders.IF_MATCH)).thenReturn(null)
        Mockito.`when`(request.getHeader(HttpHeaders.ETAG)).thenReturn("\"6253518718...\"")
        val ctx = Mockito.mock(RoutingContext::class.java)
        Mockito.`when`(ctx.request()).thenReturn(request)
        // Neither an existing nor an absent resource is refused: the request states no precondition.
        CreatePreconditions.of(ctx).check("doc", true)
        CreatePreconditions.of(ctx).check("doc", false)
    }

    /** REST-217: absent headers impose no requirement; each header imposes only its own. */
    @Test
    fun parsedHeadersImposeExactlyTheirRequestedPreconditions() {
        for (ifNoneMatch in listOf(null, "*")) {
            for (ifMatch in listOf(null, "*")) {
                val parsed = CreatePreconditions.of(contextWith(ifNoneMatch, ifMatch))
                // `If-None-Match: *` is the only one an existing resource fails on its own.
                assertEquals(ifNoneMatch != null, refusalOf(parsed, exists = true) != null, "exists: $ifNoneMatch/$ifMatch")
                // An absent resource fails any `If-Match`, and satisfies `If-None-Match: *`.
                assertEquals(ifMatch != null, refusalOf(parsed, exists = false) != null, "absent: $ifNoneMatch/$ifMatch")
            }
        }
    }

    /** Both headers: `If-None-Match` decides first (RFC 9110 §13.2.2). */
    @Test
    fun createOnlyWinsOverReplaceOnly() {
        val both = CreatePreconditions.of(contextWith("*", "*"))
        val refused = assertThrows(HttpException::class.java) { both.check("doc", true) }
        assertEquals(412, refused.statusCode)
        assertTrue(
            refused.payload?.contains("If-None-Match") == true,
            "the refusal must name the decisive header: ${refused.payload}"
        )
    }

    /** The 412 [preconditions] answers for a name that does or does not exist, or `null`. */
    private fun refusalOf(preconditions: CreatePreconditions, exists: Boolean): HttpException? = try {
        preconditions.check("doc", exists)
        null
    } catch (refused: HttpException) {
        assertEquals(412, refused.statusCode)
        refused
    }

    /** The preconditions the route reads from a request carrying these two headers. */
    private fun preconditions(ifNoneMatch: String? = null, ifMatch: String? = null): CreatePreconditions =
        CreatePreconditions.of(contextWith(ifNoneMatch, ifMatch))

    private fun contextWith(ifNoneMatch: String?, ifMatch: String?): RoutingContext {
        val request = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(request.getHeader("If-None-Match")).thenReturn(ifNoneMatch)
        // The route reads If-Match through the typed constant, as the engine-side check does.
        Mockito.`when`(request.getHeader(HttpHeaders.IF_MATCH)).thenReturn(ifMatch)
        val ctx = Mockito.mock(RoutingContext::class.java)
        Mockito.`when`(ctx.request()).thenReturn(request)
        return ctx
    }

    /** The token of the resource's current head, as a response `ETag` carries it. */
    private fun tokenOf(database: Database<JsonResourceSession>, name: String): String =
        database.beginResourceSession(name).use { session ->
            ConditionalToken.entityTag(session.resourceConfig, session.mostRecentRevisionNumber)
        }

    /** Commit one more revision of an existing resource, as a concurrent node write would. */
    private fun commitValue(database: Database<JsonResourceSession>, name: String, value: Int) {
        database.beginResourceSession(name).use { session ->
            session.beginNodeTrx().use { writer ->
                writer.moveToDocumentRoot()
                writer.moveToFirstChild()
                writer.moveToFirstChild()
                writer.moveToFirstChild()
                writer.setNumberValue(value)
                writer.commit()
            }
        }
    }

    private fun writeValue(database: Database<*>, name: String, value: Int) {
        database.beginResourceSession(name).use { session ->
            (session as JsonResourceSession).beginNodeTrx().use { writer ->
                JsonShredder.createStringReader("{\"v\":$value}").use { reader ->
                    writer.insertSubtreeAsFirstChild(reader)
                }
            }
        }
    }

    /** Database `auth` holding resource `doc` with two revisions and value 2. */
    private fun withDatabase(body: (Database<JsonResourceSession>) -> Unit) {
        val path = directory.resolve("auth")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(config("doc"))
            database.beginResourceSession("doc").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"v\":1}"))
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.moveToFirstChild()
                    writer.moveToFirstChild()
                    writer.setNumberValue(2)
                    writer.commit()
                }
            }
            body(database)
        }
    }

    private fun config(name: String): ResourceConfiguration =
        ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build()

    private fun resources(database: Database<JsonResourceSession>): Set<String> =
        database.listResources().map { it.fileName.toString() }.toSet()

    private fun revisions(database: Database<JsonResourceSession>, name: String): Int =
        database.beginResourceSession(name).use { it.mostRecentRevisionNumber }

    private fun value(database: Database<JsonResourceSession>, name: String): Int =
        database.beginResourceSession(name).use { session ->
            session.beginNodeReadOnlyTrx().use { reader ->
                reader.moveToDocumentRoot()
                reader.moveToFirstChild()
                reader.moveToFirstChild()
                reader.moveToFirstChild()
                (reader as JsonNodeReadOnlyTrx).numberValue.toInt()
            }
        }

    private fun userWith(roles: String): User {
        val user = User.fromName("precondition-test")
        user.authorizations().put("test", roles.split('|').map { RoleBasedAuthorization.create(it) }.toSet())
        return user
    }
}
