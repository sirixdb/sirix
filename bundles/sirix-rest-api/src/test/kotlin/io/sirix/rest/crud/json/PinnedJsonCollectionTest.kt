package io.sirix.rest.crud.json

import io.brackit.query.Query
import io.brackit.query.QueryException
import io.brackit.query.atomic.Int32
import io.brackit.query.jdm.DocumentException
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.json.JsonDBItem
import io.sirix.rest.AuthRole
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.Authorization
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.nio.file.Path
import java.time.Instant

/**
 * REST-403 / QRY-801 on the collection API itself: a store whose implicit-revision resolver is the
 * request's snapshot answers every selection that names no revision from the pinned revision,
 * including the selections no query issues today (the single document of a single-resource
 * database, positional access, the effective boolean value of the documents). The one part of a pin
 * the resolver cannot answer, a recorded resource that is gone, is the session store's check.
 */
@Tag("offline")
class PinnedJsonCollectionTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun everySelectionWithoutARevisionReadsThePin() {
        val snapshot = QuerySnapshot.begin(Instant.now())
        pinned(snapshot).use { store ->
            store.create("single", "res", "[1,2]")
            // The first selection of the resource records its most recent revision, 1.
            snapshot.revisionFor("single", store.lookup("single").database.beginResourceSession("res"))
            run(store, "append json 3 into jn:doc('single','res')")

            val collection = store.lookup("single")
            assertEquals(1, collection.document!!.trx.revisionNumber)
            assertEquals(1, collection.getDocument(-1)!!.trx.revisionNumber)
            assertEquals(1, collection.getDocument("res")!!.trx.revisionNumber)
            assertEquals(1, (collection.get(Int32.ONE) as JsonDBItem).trx.revisionNumber)
            // The boolean value is its pinned documents': undefined for an array document.
            assertThrows(QueryException::class.java) { collection.booleanValue() }
            // An explicit revision is served as without a snapshot.
            assertEquals(2, collection.getDocument(2)!!.trx.revisionNumber)
        }
    }

    @Test
    fun withSeveralResourcesTheSingleDocumentIsRefused() {
        pinned(QuerySnapshot.begin(Instant.now())).use { store ->
            store.create("multi", "a", "[1]")
            JsonShredder.createStringReader("[2]").use { reader -> store.lookup("multi").add("b", reader) }
            assertThrows(DocumentException::class.java) { store.lookup("multi").document }
        }
    }

    /** A resource created after the snapshot instant had no document then: the pinned collection is empty. */
    @Test
    fun aCollectionWhoseResourceCameLaterHasNoDocumentsAndIsFalse() {
        val snapshot = QuerySnapshot.decode(QuerySnapshot.begin(Instant.now()).encode())
        Thread.sleep(2)
        pinned(snapshot).use { store ->
            store.create("late", "res", "[1]")
            val collection = store.lookup("late")
            assertEquals(0, collection.size().intValue())
            assertFalse(collection.booleanValue())
            assertNull(collection.getDocument("res"))
            assertNull(collection.document)
        }
    }

    /**
     * REST-403: a resource the snapshot records but that the database no longer holds makes the
     * store's lookup answer 410, before any document of that database is read.
     */
    @Test
    fun aRecordedResourceThatIsGoneAnswers410() {
        val snapshot = QuerySnapshot.begin(Instant.now())
        pinned(snapshot).use { store ->
            store.create("gone", "deleted", "[1]")
            store.create("keep", "res", "[1]")
            // Records a resource and deletes it: the state a page after the recording one finds.
            val gone = store.lookup("gone").database
            gone.beginResourceSession("deleted").use { snapshot.revisionFor("gone", it) }
            gone.removeResource("deleted")
            snapshot.revisionFor("keep", store.lookup("keep").database.beginResourceSession("res"))

            val session = sessionStore(store, snapshot)
            val failure = assertThrows(HttpException::class.java) { session.lookup("gone") }
            assertEquals(410, failure.statusCode)
            assertEquals("Snapshot is gone: resource 'gone/deleted' no longer exists", failure.payload)
            // A pin whose resources are all there is served, at the recorded revision.
            assertEquals(1, session.lookup("keep")!!.getDocument("res")!!.trx.revisionNumber)
        }
    }

    private fun pinned(snapshot: QuerySnapshot): BasicJsonDBStore =
        BasicJsonDBStore.newBuilder()
            .location(directory)
            .implicitRevisions { database, _, session -> snapshot.revisionFor(database, session) }
            .build()

    private fun sessionStore(store: BasicJsonDBStore, snapshot: QuerySnapshot): JsonSessionDBStore =
        JsonSessionDBStore(
            Mockito.mock(RoutingContext::class.java),
            store,
            viewer(),
            Mockito.mock(AuthorizationProvider::class.java),
            resultWindow = true,
            snapshot = snapshot
        )

    private fun viewer(): User {
        val user = User.fromName("test-user")
        val authorizations: Set<Authorization> = setOf(RoleBasedAuthorization.create(AuthRole.VIEW.keycloakRole()))
        user.authorizations().put("test-provider", authorizations)
        return user
    }

    private fun run(store: BasicJsonDBStore, query: String) {
        SirixQueryContext.createWithJsonStore(store).use { ctx ->
            SirixCompileChain.createWithJsonStore(store).use { chain -> Query(chain, query).execute(ctx) }
        }
    }
}
