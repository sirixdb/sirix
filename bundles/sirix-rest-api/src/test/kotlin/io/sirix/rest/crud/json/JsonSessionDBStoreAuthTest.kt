package io.sirix.rest.crud.json

import com.google.gson.stream.JsonReader
import io.brackit.query.QueryException
import io.brackit.query.atomic.Str
import io.brackit.query.node.stream.ArrayStream
import io.brackit.query.jsonitem.`object`.ArrayObject
import io.brackit.query.atomic.QNm
import io.brackit.query.jdm.DocumentException
import io.brackit.query.jdm.Sequence
import io.brackit.query.sequence.ItemSequence
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.io.StorageType
import io.brackit.query.jdm.Stream
import io.brackit.query.jdm.json.Object
import io.sirix.query.json.JsonDBCollection
import io.sirix.query.json.JsonDBStore
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.Authorization
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import java.nio.file.Path
import java.nio.file.Files
import java.time.Instant
import org.junit.jupiter.api.io.TempDir

/**
 * Offline regression tests for #1070: the REST query endpoint runs under the VIEW role and injects
 * a [JsonSessionDBStore] into the brackit query context. A VIEW token must be rejected on every
 * write path — both the store-level create/drop/makeDir methods and the mutating methods
 * (`add`/`remove`/`delete`) of any collection it hands out (see [AuthCheckingJsonDBCollection],
 * which guards by delegation).
 *
 * These tests use plain Vert.x [User] authorizations and Mockito stubs, so they need neither a
 * running Keycloak nor Docker (run via the `offlineTest` Gradle task).
 */
@Tag("offline")
@DisplayName("JSON REST session store rejects a VIEW token on every write path (#1070)")
class JsonSessionDBStoreAuthTest {
    @TempDir
    lateinit var directory: Path


    private companion object {
        const val DB = "mydb"
    }

    private fun userWith(vararg roles: String): User {
        val user = User.fromName("test-user")
        val authorizations: Set<Authorization> = roles.map { RoleBasedAuthorization.create(it) }.toSet()
        user.authorizations().put("test-provider", authorizations)
        return user
    }

    private fun stubCollection(): JsonDBCollection {
        val collection = Mockito.mock(JsonDBCollection::class.java)
        Mockito.`when`(collection.getName()).thenReturn(DB)
        return collection
    }

    private fun assertForbidden(executable: () -> Unit) {
        val exception = assertThrows(HttpException::class.java) { executable() }
        assertEquals(403, exception.statusCode, "a VIEW token must be forbidden (403) on write paths")
    }

    @Test
    @DisplayName("Every store-level write method throws 403 and never reaches the delegate")
    fun viewTokenRejectedOnAllStoreWriteMethods() {
        val delegate = Mockito.mock(JsonDBStore::class.java)
        val ctx = Mockito.mock(RoutingContext::class.java)
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val reader = Mockito.mock(JsonReader::class.java)
        val options = Mockito.mock(Object::class.java)
        val path = Mockito.mock(Path::class.java)
        @Suppress("UNCHECKED_CAST")
        val pathStream = Mockito.mock(Stream::class.java) as Stream<Path>
        @Suppress("UNCHECKED_CAST")
        val strStream = Mockito.mock(Stream::class.java) as Stream<Str>

        val store = JsonSessionDBStore(ctx, delegate, userWith("$DB-view"), authz, resultWindow = false)

        assertForbidden { store.create(DB) }
        assertForbidden { store.create(DB, "path") }
        assertForbidden { store.create(DB, "path", options) }
        assertForbidden { store.create(DB, path) }
        assertForbidden { store.create(DB, path, options) }
        assertForbidden { store.createFromPaths(DB, pathStream) }
        assertForbidden { store.create(DB, "res", path) }
        assertForbidden { store.create(DB, "res", path, options) }
        assertForbidden { store.create(DB, "res", "json") }
        assertForbidden { store.create(DB, "res", "json", options) }
        assertForbidden { store.create(DB, "res", reader) }
        assertForbidden { store.create(DB, "res", reader, options) }
        assertForbidden { store.create(DB, setOf(reader)) }
        assertForbidden { store.create(DB, setOf(reader), options) }
        assertForbidden { store.createFromUris(DB, listOf("file:///missing.json"), options) }
        assertForbidden { store.createFromJsonStrings(DB, strStream) }
        assertForbidden { store.makeDir(DB) }
        assertForbidden { store.drop(DB) }
        assertForbidden { store.drop(DB, path) }

        // Not a single write reached the underlying store.
        Mockito.verifyNoInteractions(delegate)
    }

    @Test
    fun noCreateReplacesADatabaseWhateverRolesAreHeld() {
        val ctx = Mockito.mock(RoutingContext::class.java)
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val reader = Mockito.mock(JsonReader::class.java)
        val options = ArrayObject(emptyArray<QNm>(), emptyArray<Sequence>())
        val path = Files.writeString(directory.resolve("source.json"), "{}")
        val pathStream = ArrayStream(arrayOf(path))
        val strStream = ArrayStream(arrayOf(Str("{}")))
        BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build().use { delegate ->
            delegate.create(DB, "records", "{\"preserved\":true}")
            for (roles in listOf(arrayOf("$DB-view", "$DB-create"), arrayOf("$DB-view", "$DB-create", "$DB-delete"))) {
                val store = JsonSessionDBStore(ctx, delegate, userWith(*roles), authz, resultWindow = false)
                assertTaken { store.create(DB, "{}") }
                assertTaken { store.create(DB, "{}", options) }
                assertThrows(QueryException::class.java) { store.create(DB, path) }
                assertThrows(QueryException::class.java) { store.create(DB, path, options) }
                assertThrows(QueryException::class.java) { store.createFromPaths(DB, pathStream) }
                assertThrows(QueryException::class.java) { store.create(DB, "res", path) }
                assertThrows(QueryException::class.java) { store.create(DB, "res", path, options) }
                assertTaken { store.create(DB, "res", "{}") }
                assertTaken { store.create(DB, "res", "{}", options) }
                assertTaken { store.create(DB, "res", reader) }
                assertTaken { store.create(DB, "res", reader, options) }
                assertTaken { store.create(DB, setOf(reader)) }
                assertTaken { store.create(DB, setOf(reader), options) }
                assertThrows(QueryException::class.java) { store.createFromUris(DB, listOf(path.toUri().toString()), options) }
                assertTaken { store.createFromJsonStrings(DB, strStream) }
                assertTaken { store.createFromJsonStrings(DB, strStream, options) }

                assertEquals(setOf("records"), delegate.lookup(DB)!!.database.listResources().map { it.fileName.toString() }.toSet())
                delegate.lookup(DB)!!.database.beginResourceSession("records").use { session ->
                    assertEquals(1, session.mostRecentRevisionNumber)
                }
            }
        }
    }

    private fun assertTaken(create: () -> Unit) {
        val refusal = assertThrows(DocumentException::class.java) { create() }
        assertTrue(refusal.message!!.contains("already exists"), refusal.message)
    }

    @Test
    @DisplayName("lookup is allowed for a VIEW token and returns an authorization-checking collection")
    fun viewTokenMayLookUpButGetsGuardedCollection() {
        val delegate = Mockito.mock(JsonDBStore::class.java)
        val ctx = Mockito.mock(RoutingContext::class.java)
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val looked = stubCollection()
        Mockito.`when`(delegate.lookup(DB)).thenReturn(looked)

        val store = JsonSessionDBStore(ctx, delegate, userWith("$DB-view"), authz, resultWindow = false)

        val collection = assertDoesNotThrow<JsonDBCollection?> { store.lookup(DB) }
        assertInstanceOf(AuthCheckingJsonDBCollection::class.java, collection)
    }

    @Test
    @DisplayName("A collection handed to a VIEW token rejects add/remove/delete with 403")
    fun guardedCollectionRejectsViewTokenMutations() {
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val reader = Mockito.mock(JsonReader::class.java)
        val options = Mockito.mock(Object::class.java)
        val path = Mockito.mock(Path::class.java)
        val wrapped = stubCollection()

        val guarded = AuthCheckingJsonDBCollection(wrapped, userWith("$DB-view"), authz, resultWindow = false)

        assertForbidden { guarded.delete() }
        assertForbidden { guarded.remove(1L) }
        assertForbidden { guarded.add("res", reader, options) }
        assertForbidden { guarded.add("res", reader) }
        assertForbidden { guarded.add("{}") }
        assertForbidden { guarded.add(path) }

        // The writes were rejected before being delegated to the real collection.
        Mockito.verify(wrapped, Mockito.never()).delete()
        Mockito.verify(wrapped, Mockito.never()).remove(Mockito.anyLong())
        Mockito.verify(wrapped, Mockito.never()).add(Mockito.anyString())
        Mockito.verify(wrapped, Mockito.never()).add(Mockito.any(Path::class.java))
    }

    @Test
    @DisplayName("A VIEW token reads a revision range straight through the guarded collection")
    fun guardedCollectionDelegatesRevisionRanges() {
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val wrapped = stubCollection()
        val from = Instant.parse("2021-01-01T00:00:00Z")
        val to = from.plusSeconds(2)
        val expected: Sequence = ItemSequence()
        Mockito.`when`(wrapped.openRevisions("res", from, to)).thenReturn(expected)

        val guarded = AuthCheckingJsonDBCollection(wrapped, userWith("$DB-view"), authz, resultWindow = false)

        assertSame(expected, guarded.openRevisions("res", from, to))
        Mockito.verify(wrapped).openRevisions("res", from, to)
    }

    @Test
    @DisplayName("The store-level check still authorizes a CREATE token and reaches the delegate")
    fun createTokenIsAuthorizedAtStoreLevel() {
        val delegate = Mockito.mock(JsonDBStore::class.java)
        val ctx = Mockito.mock(RoutingContext::class.java)
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val created = stubCollection()
        Mockito.`when`(delegate.create(DB)).thenReturn(created)

        val store = JsonSessionDBStore(ctx, delegate, userWith("$DB-create"), authz, resultWindow = false)

        val collection = assertDoesNotThrow<JsonDBCollection> { store.create(DB) }
        assertInstanceOf(AuthCheckingJsonDBCollection::class.java, collection)
        Mockito.verify(delegate).create(DB)
    }

    @Test
    @DisplayName("The collection-level check still authorizes a DELETE token (remove is delegated)")
    fun deleteTokenIsAuthorizedAtCollectionLevel() {
        val authz = Mockito.mock(AuthorizationProvider::class.java)
        val wrapped = stubCollection()

        val guarded = AuthCheckingJsonDBCollection(wrapped, userWith("$DB-delete"), authz, resultWindow = false)

        assertDoesNotThrow { guarded.remove(1L) }
        Mockito.verify(wrapped).remove(1L)
    }
}
