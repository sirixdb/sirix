package io.sirix.rest.crud.xml

import io.brackit.query.Query
import io.brackit.query.atomic.Int32
import io.brackit.query.jdm.DocumentException
import io.brackit.query.node.parser.DocumentParser
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.node.BasicXmlDBStore
import io.sirix.query.node.XmlDBNode
import io.sirix.rest.crud.QuerySnapshot
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Instant

/**
 * REST-403 / QRY-801 on the XML collection API itself: every selection of a pinned collection that
 * names no revision reads the pinned one, including positional access and the effective boolean
 * value of its documents.
 */
@Tag("offline")
class SnapshotPinnedXmlDBCollectionTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun everySelectionWithoutARevisionReadsThePin() {
        BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
            store.create("single", DocumentParser("<value>seed</value>"))
            val snapshot = QuerySnapshot.begin(Instant.now())
            // The first selection of the resource records its most recent revision, 1.
            snapshot.revisionFor("single", "resource1", store.lookup("single").database.beginResourceSession("resource1"))
            run(store, "insert node <i/> into xn:doc('single','resource1', 1)/value")

            val pinned = SnapshotPinnedXmlDBCollection(store.lookup("single"), snapshot)
            assertEquals(1, pinned.document!!.trx.revisionNumber)
            assertEquals(1, pinned.getDocument("resource1")!!.trx.revisionNumber)
            assertEquals(1, (pinned.get(Int32.ONE) as XmlDBNode).trx.revisionNumber)
            assertTrue(pinned.booleanValue())
            // An explicit revision is served as without a snapshot.
            assertEquals(2, pinned.getDocument(2)!!.trx.revisionNumber)
        }
    }

    @Test
    fun withSeveralResourcesTheSingleDocumentIsRefused() {
        BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
            store.create("multi", DocumentParser("<a/>"))
            store.lookup("multi").add(DocumentParser("<b/>"))
            val pinned = SnapshotPinnedXmlDBCollection(store.lookup("multi"), QuerySnapshot.begin(Instant.now()))
            assertThrows(DocumentException::class.java) { pinned.document }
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
        BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
            store.create("late", DocumentParser("<a/>"))
            val pinned = SnapshotPinnedXmlDBCollection(store.lookup("late"), snapshot)
            assertEquals(0, pinned.size().intValue())
            assertFalse(pinned.booleanValue())
            assertNull(pinned.document)
            assertNull(pinned.getDocument("resource1"))
            // An explicit revision is served as without a snapshot.
            assertEquals(1, pinned.getDocument(1)!!.trx.revisionNumber)
        }
    }

    @Test
    fun aCollectionWithoutResourcesHasNoDocumentsAndIsFalse() {
        BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
            store.create("empty")
            val pinned = SnapshotPinnedXmlDBCollection(store.lookup("empty"), QuerySnapshot.begin(Instant.now()))
            assertEquals(0, pinned.size().intValue())
            assertFalse(pinned.booleanValue())
        }
    }

    /**
     * A resource the snapshot records but that the database no longer holds answers 410, in the
     * document sequence and in the single document alike: it must not silently drop out of them,
     * which it would if they were derived from the database's resources only.
     */
    @Test
    fun aRecordedResourceThatIsGoneAnswers410() {
        BasicXmlDBStore.newBuilder().location(directory).build().use { store ->
            store.create("gone", DocumentParser("<a/>"))
            val snapshot = QuerySnapshot.begin(Instant.now())
            // Records a resource the database does not hold: the state deleting it leaves behind.
            snapshot.revisionFor("gone", "deleted", store.lookup("gone").database.beginResourceSession("resource1"))

            val pinned = SnapshotPinnedXmlDBCollection(store.lookup("gone"), snapshot)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.size() }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.getDocuments() }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.document }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.getDocument("deleted") }.statusCode)
            // The resource the database still holds is unaffected.
            assertEquals(1, pinned.getDocument("resource1")!!.trx.revisionNumber)
        }
    }

    private fun run(store: BasicXmlDBStore, query: String) {
        SirixQueryContext.createWithNodeStore(store).use { ctx ->
            SirixCompileChain.createWithNodeStore(store).use { chain -> Query(chain, query).execute(ctx) }
        }
    }
}
