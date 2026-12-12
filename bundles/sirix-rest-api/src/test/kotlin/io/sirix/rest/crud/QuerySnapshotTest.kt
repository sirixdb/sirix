package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.sirix.exception.SirixRevisionPrunedException
import io.vertx.core.MultiMap
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64

/**
 * REST-402 / REST-403 (spec/REST-api.md): the snapshot token and the revision an implicit selection
 * reads under it, against a session whose head and history are stated by the test.
 */
@Tag("offline")
class QuerySnapshotTest {

    private val began: Instant = Instant.parse("2026-12-09T16:30:45.123456Z")

    // REST-403: resolution ----------------------------------------------------------------------

    /** Without a token an implicit selection reads the head and the token records it. */
    @Test
    fun aNewSnapshotReadsTheHeadAndRecordsIt() {
        val snapshot = QuerySnapshot.begin(began)
        assertEquals(7, snapshot.revisionFor("db", session(head = 7, incarnation = 42L, atInstant = 3, resource = "res")))
        // Recorded: the snapshot is gone with the resource and the database it read, and has
        // nothing to say about a database it never read.
        assertEquals(
            "Snapshot is gone: resource 'db/res' no longer exists",
            assertThrows(HttpException::class.java) {
                snapshot.requireRecordedResourcesExist("db", emptyDatabase())
            }.payload
        )
        assertEquals(
            410,
            assertThrows(HttpException::class.java) {
                snapshot.requireRecordedDatabaseExists("db", exists = false)
            }.statusCode
        )
        snapshot.requireRecordedDatabaseExists("other", exists = false)
        // The recorded revision holds after the head moved.
        val continued = QuerySnapshot.decode(snapshot.encode())
        assertEquals(7, continued.revisionFor("db", session(head = 9, incarnation = 42L, atInstant = 9, resource = "res")))
    }

    /** A continued snapshot reads an unrecorded resource at the snapshot instant, then keeps that revision. */
    @Test
    fun aContinuedSnapshotReadsAnUnrecordedResourceAtItsInstant() {
        val continued = QuerySnapshot.decode(QuerySnapshot.begin(began).encode())
        val other = session(head = 5, incarnation = 1L, atInstant = 2, resource = "other")
        assertEquals(2, continued.revisionFor("db", other))
        Mockito.verify(other).getRevisionNumber(began, 5)
        assertEquals(
            "Snapshot is gone: resource 'db/other' no longer exists",
            assertThrows(HttpException::class.java) {
                continued.requireRecordedResourcesExist("db", emptyDatabase())
            }.payload
        )
        val later = QuerySnapshot.decode(continued.encode())
        assertEquals(2, later.revisionFor("db", session(head = 8, incarnation = 1L, atInstant = 6, resource = "other")))
    }

    @Test
    fun aReplacedResourceIsGone() {
        val token = QuerySnapshot.begin(began).also { it.revisionFor("db", session(3, 42L, 3, resource = "res")) }.encode()
        val failure = assertThrows(HttpException::class.java) {
            QuerySnapshot.decode(token).revisionFor("db", session(head = 3, incarnation = 43L, atInstant = 3, resource = "res"))
        }
        assertEquals(410, failure.statusCode)
    }

    @Test
    fun aRecordedRevisionBeyondTheHeadIsRefused() {
        val token = QuerySnapshot.begin(began).also { it.revisionFor("db", session(4, 42L, 4, resource = "res")) }.encode()
        val snapshot = QuerySnapshot.decode(token)
        assertEquals(4, snapshot.revisionFor("db", session(head = 4, incarnation = 42L, atInstant = 4, resource = "res")))
        val failure = assertThrows(HttpException::class.java) {
            snapshot.revisionFor("db", session(head = 3, incarnation = 42L, atInstant = 3, resource = "res"))
        }
        assertEquals(400, failure.statusCode)
    }

    @Test
    fun aPrunedPinnedRevisionIsGone() {
        val pruned = SirixRevisionPrunedException(2, began)
        val failure = assertThrows(HttpException::class.java) {
            QuerySnapshot.openPinned<Unit> { throw IllegalStateException("wrapped", pruned) }
        }
        assertEquals(410, failure.statusCode)
        assertSame(pruned, failure.cause?.cause)
        val other = IllegalStateException("other")
        assertSame(other, assertThrows(IllegalStateException::class.java) { QuerySnapshot.openPinned<Unit> { throw other } })
        assertEquals(5, QuerySnapshot.openPinned { 5 })
    }

    // REST-402: the token ------------------------------------------------------------------------

    /** The token is a function of its content: no new pin, the identical token. */
    @Test
    fun aTokenWithoutNewPinsIsReturnedUnchanged() {
        val first = QuerySnapshot.begin(began)
        first.revisionFor("b", session(2, 7L, 2, resource = "y"))
        first.revisionFor("a", session(1, -1L, 1, resource = "x"))
        first.revisionFor("b", session(3, 0L, 3, resource = "x"))
        val token = first.encode()
        val continued = QuerySnapshot.decode(token)
        assertEquals(token, continued.encode())
        assertEquals(began, continued.instant)
        assertEquals(1, continued.revisionFor("a", session(5, -1L, 5, resource = "x")))
        assertEquals(token, continued.encode())
        continued.revisionFor("c", session(5, 9L, 4, resource = "z"))
        assertNotEquals(token, continued.encode())
    }

    @Test
    fun theSnapshotInstantHasMicrosecondPrecision() {
        val snapshot = QuerySnapshot.begin(Instant.parse("2026-12-09T16:30:45.123456789Z"))
        assertEquals(began, snapshot.instant)
        assertEquals(began, QuerySnapshot.decode(snapshot.encode()).instant)
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "not a token",
            "",
            "[1]",
            "{}",
            """{"v":2,"t":"2026-12-09T16:30:45.123456Z","r":{}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{},"x":0}""",
            """{"v":1,"t":"yesterday","r":{}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.1234567Z","r":{}}""",
            """{"v":1,"t":1,"r":{}}""",
            """{"v":1,"r":{},"x":0}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","x":{}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":[]}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":1}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":1}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":-1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1.5,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":4294967296,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"2a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"000000000000002A"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"00000000000000g0"}}}}""",
            // The characters adjacent to the two hex ranges.
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"00000000000000/0"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"00000000000000:0"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"00000000000000`0"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":1,"i":"000000000000002a","x":0}}}}""",
            // CONF-105: a name no request can address names no database and no resource.
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"":{"res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"..":{"res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"../db":{"res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"/db":{"res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db/sub":{"res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{".":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"..":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"../res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"sub/res":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res/":{"n":1,"i":"000000000000002a"}}}}""",
            """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res/.":{"n":1,"i":"000000000000002a"}}}}"""
        ]
    )
    fun aTokenThisServerDidNotIssueIsRefused(content: String) {
        val token = if (content == "not a token") content else encode(content)
        val failure = assertThrows(HttpException::class.java) { QuerySnapshot.decode(token) }
        assertEquals(400, failure.statusCode)
        assertEquals("Malformed snapshot token", failure.payload)
    }

    /** Revision 0 and every lowercase hex digit of an incarnation id are part of a well-formed pin. */
    @ParameterizedTest
    @CsvSource("0,ffffffffffffffff,-1", "3,0123456789abcdef,81985529216486895", "1,000000000000002a,42")
    fun aWellFormedTokenIsAccepted(revision: Int, incarnationId: String, incarnation: Long) {
        val snapshot = QuerySnapshot.decode(
            encode("""{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"db":{"res":{"n":$revision,"i":"$incarnationId"}}}}""")
        )
        assertEquals(
            revision,
            snapshot.revisionFor("db", session(head = 3, incarnation = incarnation, atInstant = 0, resource = "res"))
        )
    }

    /**
     * Every name a request can address round-trips: the canonical single relative name of a
     * database directory or of a resource in one (CONF-105), whatever characters it is written in.
     */
    @ParameterizedTest
    @CsvSource("db,res", "my-db_1,my.resource-2", "db.2,res..2", "\u0434\u0431,\u0440\u0435\u0441\u0443\u0440\u0441")
    fun aTokenRoundTripsTheNamesTheApiAccepts(database: String, resource: String) {
        val snapshot = QuerySnapshot.begin(began)
        assertEquals(3, snapshot.revisionFor(database, session(head = 3, incarnation = 42L, atInstant = 0, resource = resource)))
        val continued = QuerySnapshot.decode(snapshot.encode())
        assertEquals(3, continued.revisionFor(database, session(head = 9, incarnation = 42L, atInstant = 9, resource = resource)))
    }

    /**
     * A spelling a query literal may carry but a path parameter never does - `./res`, `res/`,
     * `./db` - records the canonical pin (CONF-105): one target has one pin however the requests of
     * a snapshot spell it, and the token this server issues is one it decodes again.
     */
    @Test
    fun anAliasedSpellingRecordsTheCanonicalPin() {
        val snapshot = QuerySnapshot.begin(began)
        assertEquals(4, snapshot.revisionFor("./db", session(head = 4, incarnation = 42L, atInstant = 0, resource = "res")))
        // The canonical spelling of the same target finds that pin instead of recording a second.
        assertEquals(4, snapshot.revisionFor("db", session(head = 9, incarnation = 42L, atInstant = 9, resource = "res")))
        assertEquals(
            """{"v":1,"t":"$began","r":{"db":{"res":{"n":4,"i":"000000000000002a"}}}}""",
            String(Base64.getUrlDecoder().decode(snapshot.encode()), StandardCharsets.UTF_8)
        )
        val continued = QuerySnapshot.decode(snapshot.encode())
        assertEquals(4, continued.revisionFor("db/", session(head = 9, incarnation = 42L, atInstant = 9, resource = "res")))
        // The recorded-target checks answer for every spelling of the database they are asked about.
        assertEquals(
            410,
            assertThrows(HttpException::class.java) {
                continued.requireRecordedResourcesExist("./db", emptyDatabase())
            }.statusCode
        )
        assertEquals(
            410,
            assertThrows(HttpException::class.java) {
                continued.requireRecordedDatabaseExists("./db", exists = false)
            }.statusCode
        )
    }

    // REST-402: the request ----------------------------------------------------------------------

    @Test
    fun theRequestTokenComesFromTheQueryStringFirstThenTheBody() {
        val queryToken = QuerySnapshot.begin(began).encode()
        val bodyToken = QuerySnapshot.begin(began.plusSeconds(1)).encode()
        assertEquals(queryToken, QuerySnapshot.tokenOf(request(queryToken), JsonObject().put("snapshot", bodyToken)))
        assertEquals(bodyToken, QuerySnapshot.tokenOf(request(null), JsonObject().put("snapshot", bodyToken)))
        assertNull(QuerySnapshot.tokenOf(request(null), null))
        assertNull(QuerySnapshot.tokenOf(request(null), JsonObject().putNull("snapshot")))
    }

    @Test
    fun aPagedRequestWithoutATokenBeginsASnapshotAndAnUnpagedOneHasNone() {
        assertNull(QuerySnapshot.fromRequest(null, paged = false))
        val before = Instant.now().minusSeconds(1)
        val begun = QuerySnapshot.fromRequest(null, paged = true)
        assertTrue(begun != null && begun.instant.isAfter(before) && !begun.instant.isAfter(Instant.now()))
        // A new snapshot reads heads, not the instant.
        assertEquals(6, begun!!.revisionFor("db", session(head = 6, incarnation = 1L, atInstant = 0, resource = "res")))
    }

    /** A paged request that sends a token continues that snapshot, instant and pins included. */
    @Test
    fun aPagedRequestWithATokenContinuesItsSnapshot() {
        val token = encode("""{"v":1,"t":"$began","r":{"db":{"res":{"n":2,"i":"000000000000002a"}}}}""")
        val continued = QuerySnapshot.fromRequest(token, paged = true)
        assertEquals(began, continued?.instant)
        assertEquals(2, continued!!.revisionFor("db", session(head = 5, incarnation = 42L, atInstant = 0, resource = "res")))
    }

    @Test
    fun aBodyTokenThatIsNotAStringIsRefused() {
        val failure = assertThrows(HttpException::class.java) {
            QuerySnapshot.tokenOf(request(null), JsonObject().put("snapshot", 5))
        }
        assertEquals(400, failure.statusCode)
    }

    /**
     * A target the snapshot records and that is gone makes the snapshot gone (410); a target it
     * records nothing about is not its business, and its absence is answered as without a token.
     */
    @Test
    fun aRecordedTargetThatIsGoneIsRefused() {
        val snapshot = QuerySnapshot.begin(began)
        snapshot.revisionFor("db", session(head = 2, incarnation = 1L, atInstant = 0, resource = "res"))
        snapshot.revisionFor("db", session(head = 3, incarnation = 2L, atInstant = 0, resource = "keep"))
        val database = Mockito.mock(Database::class.java)
        Mockito.`when`(database.existsResource(Mockito.anyString())).thenReturn(true)

        snapshot.requireRecordedDatabaseExists("db", exists = true)
        snapshot.requireRecordedDatabaseExists("other", exists = false)
        snapshot.requireRecordedResourcesExist("db", database)
        snapshot.requireRecordedResourcesExist("other", database)

        // Validation is fresh for every request: the page that finds the resource gone is refused.
        Mockito.`when`(database.existsResource("keep")).thenReturn(false)
        val resourceGone = assertThrows(HttpException::class.java) {
            QuerySnapshot.decode(snapshot.encode()).requireRecordedResourcesExist("db", database)
        }
        assertEquals(410, resourceGone.statusCode)
        assertEquals("Snapshot is gone: resource 'db/keep' no longer exists", resourceGone.payload)

        val databaseGone = assertThrows(HttpException::class.java) {
            snapshot.requireRecordedDatabaseExists("db", exists = false)
        }
        assertEquals(410, databaseGone.statusCode)
        assertEquals("Snapshot is gone: database 'db' no longer exists", databaseGone.payload)
    }

    /**
     * REST-403: one request checks each recorded resource against the file system once, however
     * many times its query looks the database up; a resource first recorded while the query runs is
     * checked by the next lookup that covers it, and the next request checks everything again.
     */
    @Test
    fun aRequestChecksEachRecordedResourceOnce() {
        val snapshot = QuerySnapshot.begin(began)
        snapshot.revisionFor("db", session(head = 2, incarnation = 1L, atInstant = 0, resource = "first"))
        snapshot.revisionFor("db", session(head = 3, incarnation = 2L, atInstant = 0, resource = "second"))
        snapshot.revisionFor("other", session(head = 1, incarnation = 3L, atInstant = 0, resource = "only"))
        val checks = mutableMapOf<String, Int>()
        val database = Mockito.mock(Database::class.java)
        Mockito.`when`(database.existsResource(Mockito.anyString())).thenAnswer { invocation ->
            val resource = invocation.getArgument<String>(0)
            checks[resource] = (checks[resource] ?: 0) + 1
            true
        }

        val request = QuerySnapshot.decode(snapshot.encode())
        repeat(3) { request.requireRecordedResourcesExist("db", database) }
        assertEquals(mapOf("first" to 1, "second" to 1), checks)

        request.revisionFor("db", session(head = 4, incarnation = 4L, atInstant = 0, resource = "late"))
        repeat(2) { request.requireRecordedResourcesExist("db", database) }
        assertEquals(mapOf("first" to 1, "second" to 1, "late" to 1), checks)

        request.requireRecordedResourcesExist("other", database)
        assertEquals(mapOf("first" to 1, "second" to 1, "late" to 1, "only" to 1), checks)

        QuerySnapshot.decode(request.encode()).requireRecordedResourcesExist("db", database)
        assertEquals(mapOf("first" to 2, "second" to 2, "late" to 2, "only" to 1), checks)
    }

    // Helpers -----------------------------------------------------------------------------------

    private fun encode(json: String): String =
        Base64.getUrlEncoder().withoutPadding().encodeToString(json.toByteArray(StandardCharsets.UTF_8))

    /** A database that holds no resource: every resource a snapshot records for it is gone. */
    private fun emptyDatabase(): Database<*> {
        val database = Mockito.mock(Database::class.java)
        Mockito.`when`(database.existsResource(Mockito.anyString())).thenReturn(false)
        return database
    }

    private fun session(head: Int, incarnation: Long, atInstant: Int, resource: String): ResourceSession<*, *> {
        val configuration = Mockito.mock(ResourceConfiguration::class.java)
        Mockito.`when`(configuration.incarnationId).thenReturn(incarnation)
        // The engine opens a resource under its canonical name, which is what a pin records.
        Mockito.`when`(configuration.name).thenReturn(resource)
        val session = Mockito.mock(ResourceSession::class.java)
        Mockito.`when`(session.mostRecentRevisionNumber).thenReturn(head)
        Mockito.`when`(session.resourceConfig).thenReturn(configuration)
        Mockito.`when`(session.getRevisionNumber(Mockito.any(Instant::class.java), Mockito.eq(head))).thenReturn(atInstant)
        return session
    }

    private fun request(token: String?): RoutingContext {
        val context = Mockito.mock(RoutingContext::class.java)
        Mockito.`when`(context.queryParam("snapshot")).thenReturn(if (token == null) emptyList() else listOf(token))
        Mockito.`when`(context.queryParams()).thenReturn(MultiMap.caseInsensitiveMultiMap())
        return context
    }
}
