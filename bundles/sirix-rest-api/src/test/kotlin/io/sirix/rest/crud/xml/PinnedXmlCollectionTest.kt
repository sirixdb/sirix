package io.sirix.rest.crud.xml

import io.brackit.query.Query
import io.brackit.query.atomic.Int32
import io.brackit.query.jdm.DocumentException
import io.brackit.query.node.parser.DocumentParser
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.query.node.XmlDBNode
import io.sirix.rest.AuthRole
import io.sirix.rest.crud.QuerySnapshot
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
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.nio.file.Path
import java.time.Instant

/**
 * REST-403 / QRY-801 on the XML collection API: a store whose implicit-revision resolver is the
 * request's snapshot answers every selection that names no revision from the pinned revision,
 * positional access and the effective boolean value of its documents included. The one part of a
 * pin the resolver cannot answer, a recorded resource that is gone, is the session store's check.
 */
@Tag("offline")
class PinnedXmlCollectionTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun everySelectionWithoutARevisionReadsThePin() {
        val snapshot = QuerySnapshot.begin(Instant.now())
        pinned(snapshot).use { store ->
            store.create("single", DocumentParser("<value>seed</value>"))
            // The first selection of the resource records its most recent revision, 1.
            snapshot.revisionFor("single", store.lookup("single").database.beginResourceSession("resource1"))
            run(store, "insert node <i/> into xn:doc('single','resource1', 1)/value")

            val collection = store.lookup("single")
            assertEquals(1, collection.document!!.trx.revisionNumber)
            assertEquals(1, collection.getDocument("resource1")!!.trx.revisionNumber)
            assertEquals(1, (collection.get(Int32.ONE) as XmlDBNode).trx.revisionNumber)
            assertTrue(collection.booleanValue())
            // An explicit revision is served as without a snapshot.
            assertEquals(2, collection.getDocument(2)!!.trx.revisionNumber)
        }
    }

    @Test
    fun withSeveralResourcesTheSingleDocumentIsRefused() {
        pinned(QuerySnapshot.begin(Instant.now())).use { store ->
            store.create("multi", DocumentParser("<a/>"))
            store.lookup("multi").add(DocumentParser("<b/>"))
            assertThrows(DocumentException::class.java) { store.lookup("multi").document }
        }
    }

    /**
     * A resource whose pin resolves to revision 0, the internal empty state, held no document at
     * the snapshot instant: it contributes none, and the single document of the one-resource
     * collection is empty too. The JSON collection answers the same.
     */
    @Test
    fun aResourceCreatedAfterTheSnapshotContributesNoDocument() {
        val snapshot = QuerySnapshot.decode(QuerySnapshot.begin(Instant.now()).encode())
        Thread.sleep(2)
        pinned(snapshot).use { store ->
            store.create("late", DocumentParser("<a/>"))
            val collection = store.lookup("late")
            assertEquals(0, collection.size().intValue())
            assertFalse(collection.booleanValue())
            assertNull(collection.document)
            assertNull(collection.getDocument("resource1"))
            // An explicit revision is served as without a snapshot.
            assertEquals(1, collection.getDocument(1)!!.trx.revisionNumber)
        }
    }

    @Test
    fun aCollectionWithoutResourcesHasNoDocumentsAndIsFalse() {
        pinned(QuerySnapshot.begin(Instant.now())).use { store ->
            store.create("empty")
            val collection = store.lookup("empty")
            assertEquals(0, collection.size().intValue())
            assertFalse(collection.booleanValue())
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
            store.create("gone", DocumentParser("<a/>"))
            store.create("keep", DocumentParser("<b/>"))
            // Records a resource and deletes it: the state a page after the recording one finds.
            val gone = store.lookup("gone").database
            gone.beginResourceSession("resource1").use { snapshot.revisionFor("gone", it) }
            gone.removeResource("resource1")
            snapshot.revisionFor("keep", store.lookup("keep").database.beginResourceSession("resource1"))

            val session = sessionStore(store, snapshot)
            val failure = assertThrows(HttpException::class.java) { session.lookup("gone") }
            assertEquals(410, failure.statusCode)
            assertEquals("Snapshot is gone: resource 'gone/resource1' no longer exists", failure.payload)
            // A pin whose resources are all there is served, at the recorded revision.
            assertEquals(1, session.lookup("keep")!!.getDocument("resource1")!!.trx.revisionNumber)
        }
    }

    private fun pinned(snapshot: QuerySnapshot): BasicXmlDBStore =
        BasicXmlDBStore.newBuilder()
            .location(directory)
            .implicitRevisions { database, _, session -> snapshot.revisionFor(database, session) }
            .build()

    private fun sessionStore(store: BasicXmlDBStore, snapshot: QuerySnapshot): XmlSessionDBStore =
        XmlSessionDBStore(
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

    private fun run(store: BasicXmlDBStore, query: String) {
        SirixQueryContext.createWithNodeStore(store).use { ctx ->
            SirixCompileChain.createWithNodeStore(store).use { chain -> Query(chain, query).execute(ctx) }
        }
    }
}
