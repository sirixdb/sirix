package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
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
import java.nio.file.Path
import java.time.Instant
import java.util.Base64

/**
 * REST-402 / REST-403 (spec/REST-api.md): the snapshot token and the revision an implicit selection
 * reads under it, against a session whose head and history are stated by the test.
 */
@Tag("offline")
class QuerySnapshotTest {

    private val began: Instant = Instant.parse("2026-12-09T16:30:45.123456Z")

    /** The store location every database of a test lies in. */
    private val location: Path = Path.of("/sirix")

    // REST-403: resolution ----------------------------------------------------------------------

    /** Without a token an implicit selection reads the head and the token records it. */
    @Test
    fun aNewSnapshotReadsTheHeadAndRecordsIt() {
        val snapshot = QuerySnapshot.begin(began)
        assertEquals(7, snapshot.revisionFor(session(head = 7, incarnation = 42L, atInstant = 3, resource = "res")))
        // Recorded: the snapshot is gone with the resource and the database it read, and has
        // nothing to say about a database it never read.
        assertEquals(
            "Snapshot is gone: resource 'db/res' no longer exists",
            assertThrows(HttpException::class.java) {
                snapshot.requireRecordedResourcesExist(emptyDatabase("db"))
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
        assertEquals(7, continued.revisionFor(session(head = 9, incarnation = 42L, atInstant = 9, resource = "res")))
    }

    /** A continued snapshot reads an unrecorded resource at the snapshot instant, then keeps that revision. */
    @Test
    fun aContinuedSnapshotReadsAnUnrecordedResourceAtItsInstant() {
        val continued = QuerySnapshot.decode(QuerySnapshot.begin(began).encode())
        val other = session(head = 5, incarnation = 1L, atInstant = 2, resource = "other")
        assertEquals(2, continued.revisionFor(other))
        Mockito.verify(other).getRevisionNumber(began, 5)
        assertEquals(
            "Snapshot is gone: resource 'db/other' no longer exists",
            assertThrows(HttpException::class.java) {
                continued.requireRecordedResourcesExist(emptyDatabase("db"))
            }.payload
        )
        val later = QuerySnapshot.decode(continued.encode())
        assertEquals(2, later.revisionFor(session(head = 8, incarnation = 1L, atInstant = 6, resource = "other")))
    }

    @Test
    fun aReplacedResourceIsGone() {
        val token = QuerySnapshot.begin(began).also { it.revisionFor(session(3, 42L, 3, resource = "res")) }.encode()
        val failure = assertThrows(HttpException::class.java) {
            QuerySnapshot.decode(token).revisionFor(session(head = 3, incarnation = 43L, atInstant = 3, resource = "res"))
        }
        assertEquals(410, failure.statusCode)
    }

    @Test
    fun aRecordedRevisionBeyondTheHeadIsRefused() {
        val token = QuerySnapshot.begin(began).also { it.revisionFor(session(4, 42L, 4, resource = "res")) }.encode()
        val snapshot = QuerySnapshot.decode(token)
        assertEquals(4, snapshot.revisionFor(session(head = 4, incarnation = 42L, atInstant = 4, resource = "res")))
        val failure = assertThrows(HttpException::class.java) {
            snapshot.revisionFor(session(head = 3, incarnation = 42L, atInstant = 3, resource = "res"))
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
        first.revisionFor(session(2, 7L, 2, resource = "y", database = "b"))
        first.revisionFor(session(1, -1L, 1, resource = "x", database = "a"))
        first.revisionFor(session(3, 0L, 3, resource = "x", database = "b"))
        val token = first.encode()
        val continued = QuerySnapshot.decode(token)
        assertEquals(token, continued.encode())
        assertEquals(began, continued.instant)
        assertEquals(1, continued.revisionFor(session(5, -1L, 5, resource = "x", database = "a")))
        assertEquals(token, continued.encode())
        continued.revisionFor(session(5, 9L, 4, resource = "z", database = "c"))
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
            snapshot.revisionFor(session(head = 3, incarnation = incarnation, atInstant = 0, resource = "res"))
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
        val recording = session(head = 3, incarnation = 42L, atInstant = 0, resource = resource, database = database)
        assertEquals(3, snapshot.revisionFor(recording))
        val continued = QuerySnapshot.decode(snapshot.encode())
        val next = session(head = 9, incarnation = 42L, atInstant = 9, resource = resource, database = database)
        assertEquals(3, continued.revisionFor(next))
    }

    /**
     * A pin names its target as the engine opened it (CONF-105): the resource by its own name, its
     * database by the directory the resource lies in. One target therefore has one pin however the
     * requests of a snapshot spell it - a query literal may carry `./db` or `db/`, which a path
     * parameter never does - and the token this server issues is one it decodes again.
     */
    @Test
    fun aPinNamesTheDirectoryTheResourceLiesIn() {
        val snapshot = QuerySnapshot.begin(began)
        val aliased = session(head = 4, incarnation = 42L, atInstant = 0, resource = "res", database = "./db")
        assertEquals(4, snapshot.revisionFor(aliased))
        // Another spelling of the one directory finds that pin instead of recording a second.
        val trailing = session(head = 9, incarnation = 42L, atInstant = 9, resource = "res", database = "db/")
        assertEquals(4, snapshot.revisionFor(trailing))
        assertEquals(
            """{"v":1,"t":"$began","r":{"db":{"res":{"n":4,"i":"000000000000002a"}}}}""",
            String(Base64.getUrlDecoder().decode(snapshot.encode()), StandardCharsets.UTF_8)
        )
        val continued = QuerySnapshot.decode(snapshot.encode())
        assertEquals(4, continued.revisionFor(session(head = 9, incarnation = 42L, atInstant = 9, resource = "res")))
        // An open database answers for the directory it lies in, whatever the request spelled.
        assertEquals(
            410,
            assertThrows(HttpException::class.java) {
                continued.requireRecordedResourcesExist(emptyDatabase("./db"))
            }.statusCode
        )
        // Only a lookup that found no database resolves the name it was given: a spelling of the
        // recorded database is the snapshot's business, a name that names no directory of the
        // location is not.
        assertEquals(
            410,
            assertThrows(HttpException::class.java) {
                continued.requireRecordedDatabaseExists("./db", exists = false)
            }.statusCode
        )
        continued.requireRecordedDatabaseExists("db/sub", exists = false)
        continued.requireRecordedDatabaseExists("", exists = false)
    }

    /**
     * Resolving a revision is work this request does per query row (AGENTS.md, low-latency hot
     * paths), and an open resource does not move: the walk to its database directory happens once
     * per resource configuration, and the memo belongs to the request that made it.
     */
    @Test
    fun theDatabaseOfAnOpenResourceIsWalkedOncePerRequest() {
        val snapshot = QuerySnapshot.begin(began)
        val pinned = session(head = 4, incarnation = 1L, atInstant = 0, resource = "res", database = "./db")
        repeat(3) { assertEquals(4, snapshot.revisionFor(pinned)) }
        Mockito.verify(pinned.resourceConfig, Mockito.times(1)).resource
        // Another resource of the same database is its own configuration, walked once for itself.
        val other = session(head = 4, incarnation = 2L, atInstant = 0, resource = "other", database = "db")
        repeat(2) { assertEquals(4, snapshot.revisionFor(other)) }
        Mockito.verify(other.resourceConfig, Mockito.times(1)).resource
        assertEquals(
            """{"v":1,"t":"$began","r":{"db":{"other":{"n":4,"i":"0000000000000002"},""" +
                """"res":{"n":4,"i":"0000000000000001"}}}}""",
            String(Base64.getUrlDecoder().decode(snapshot.encode()), StandardCharsets.UTF_8)
        )
        // The next page is another request: it walks for itself and caches nothing across the two.
        assertEquals(4, QuerySnapshot.decode(snapshot.encode()).revisionFor(pinned))
        Mockito.verify(pinned.resourceConfig, Mockito.times(2)).resource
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
        assertEquals(6, begun!!.revisionFor(session(head = 6, incarnation = 1L, atInstant = 0, resource = "res")))
    }

    /** A paged request that sends a token continues that snapshot, instant and pins included. */
    @Test
    fun aPagedRequestWithATokenContinuesItsSnapshot() {
        val token = encode("""{"v":1,"t":"$began","r":{"db":{"res":{"n":2,"i":"000000000000002a"}}}}""")
        val continued = QuerySnapshot.fromRequest(token, paged = true)
        assertEquals(began, continued?.instant)
        assertEquals(2, continued!!.revisionFor(session(head = 5, incarnation = 42L, atInstant = 0, resource = "res")))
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
        snapshot.revisionFor(session(head = 2, incarnation = 1L, atInstant = 0, resource = "res"))
        snapshot.revisionFor(session(head = 3, incarnation = 2L, atInstant = 0, resource = "keep"))
        val missing = mutableSetOf<String>()
        val recorded = database("db") { it !in missing }

        snapshot.requireRecordedDatabaseExists("db", exists = true)
        snapshot.requireRecordedDatabaseExists("other", exists = false)
        snapshot.requireRecordedResourcesExist(recorded)
        snapshot.requireRecordedResourcesExist(database("other") { true })

        // Validation is fresh for every request: the page that finds the resource gone is refused.
        missing.add("keep")
        val resourceGone = assertThrows(HttpException::class.java) {
            QuerySnapshot.decode(snapshot.encode()).requireRecordedResourcesExist(recorded)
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
        snapshot.revisionFor(session(head = 2, incarnation = 1L, atInstant = 0, resource = "first"))
        snapshot.revisionFor(session(head = 3, incarnation = 2L, atInstant = 0, resource = "second"))
        snapshot.revisionFor(session(head = 1, incarnation = 3L, atInstant = 0, resource = "only", database = "other"))
        val checks = mutableMapOf<String, Int>()
        val counting = { resource: String ->
            checks[resource] = (checks[resource] ?: 0) + 1
            true
        }
        val counted = database("db", counting)

        val request = QuerySnapshot.decode(snapshot.encode())
        repeat(3) { request.requireRecordedResourcesExist(counted) }
        assertEquals(mapOf("first" to 1, "second" to 1), checks)

        request.revisionFor(session(head = 4, incarnation = 4L, atInstant = 0, resource = "late"))
        repeat(2) { request.requireRecordedResourcesExist(counted) }
        assertEquals(mapOf("first" to 1, "second" to 1, "late" to 1), checks)

        request.requireRecordedResourcesExist(database("other", counting))
        assertEquals(mapOf("first" to 1, "second" to 1, "late" to 1, "only" to 1), checks)

        QuerySnapshot.decode(request.encode()).requireRecordedResourcesExist(counted)
        assertEquals(mapOf("first" to 2, "second" to 2, "late" to 2, "only" to 1), checks)
    }

    // Helpers -----------------------------------------------------------------------------------

    private fun encode(json: String): String =
        Base64.getUrlEncoder().withoutPadding().encodeToString(json.toByteArray(StandardCharsets.UTF_8))

    /** A database that holds no resource: every resource a snapshot records for it is gone. */
    private fun emptyDatabase(name: String): Database<*> = database(name) { false }

    /** A database the engine opened at [name] under [location], holding what [holds] answers. */
    private fun database(name: String, holds: (String) -> Boolean): Database<*> {
        val database = Mockito.mock(Database::class.java)
        Mockito.`when`(database.databaseConfig).thenReturn(DatabaseConfiguration(location.resolve(name)))
        Mockito.`when`(database.existsResource(Mockito.anyString()))
            .thenAnswer { holds(it.getArgument<String>(0)) }
        return database
    }

    private fun session(
        head: Int, incarnation: Long, atInstant: Int, resource: String, database: String = "db"
    ): ResourceSession<*, *> {
        val configuration = Mockito.mock(ResourceConfiguration::class.java)
        Mockito.`when`(configuration.incarnationId).thenReturn(incarnation)
        // The engine opens a resource under its canonical name, in its database's directory: the
        // identity a pin records.
        Mockito.`when`(configuration.name).thenReturn(resource)
        Mockito.`when`(configuration.resource).thenReturn(
            location.resolve(database).resolve(DatabaseConfiguration.DatabasePaths.DATA.file).resolve(resource)
        )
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
