package io.sirix.rest.crud.json

import io.brackit.query.Query
import io.brackit.query.QueryException
import io.brackit.query.atomic.Int32
import io.brackit.query.jdm.DocumentException
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.json.JsonDBItem
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Instant

/**
 * REST-403 / QRY-801 on the collection API itself: every selection of a pinned collection that names
 * no revision reads the pinned one, including those no query issues today (the single document of a
 * single-resource database, positional access, the effective boolean value of the documents).
 */
@Tag("offline")
class SnapshotPinnedJsonDBCollectionTest {

    @TempDir
    lateinit var directory: Path

    @Test
    fun everySelectionWithoutARevisionReadsThePin() {
        BasicJsonDBStore.newBuilder().location(directory).build().use { store ->
            store.create("single", "res", "[1,2]")
            val snapshot = QuerySnapshot.begin(Instant.now())
            // The first selection of the resource records its most recent revision, 1.
            snapshot.revisionFor("single", "res", store.lookup("single").database.beginResourceSession("res"))
            run(store, "append json 3 into jn:doc('single','res')")

            val pinned = SnapshotPinnedJsonDBCollection(store.lookup("single"), snapshot)
            assertEquals(1, pinned.document!!.trx.revisionNumber)
            assertEquals(1, pinned.getDocument(-1)!!.trx.revisionNumber)
            assertEquals(1, pinned.getDocument("res")!!.trx.revisionNumber)
            assertEquals(1, (pinned.get(Int32.ONE) as JsonDBItem).trx.revisionNumber)
            // The boolean value is its pinned documents': undefined for an array document.
            assertThrows(QueryException::class.java) { pinned.booleanValue() }
            // An explicit revision is served as without a snapshot.
            assertEquals(2, pinned.getDocument(2)!!.trx.revisionNumber)
        }
    }

    @Test
    fun withSeveralResourcesTheSingleDocumentIsRefused() {
        BasicJsonDBStore.newBuilder().location(directory).build().use { store ->
            store.create("multi", "a", "[1]")
            JsonShredder.createStringReader("[2]").use { reader -> store.lookup("multi").add("b", reader) }
            val pinned = SnapshotPinnedJsonDBCollection(store.lookup("multi"), QuerySnapshot.begin(Instant.now()))
            assertThrows(DocumentException::class.java) { pinned.document }
        }
    }

    /** A resource created after the snapshot instant had no document then: the pinned collection is empty. */
    @Test
    fun aCollectionWhoseResourceCameLaterHasNoDocumentsAndIsFalse() {
        val snapshot = QuerySnapshot.decode(QuerySnapshot.begin(Instant.now()).encode())
        Thread.sleep(2)
        BasicJsonDBStore.newBuilder().location(directory).build().use { store ->
            store.create("late", "res", "[1]")
            val pinned = SnapshotPinnedJsonDBCollection(store.lookup("late"), snapshot)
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
        BasicJsonDBStore.newBuilder().location(directory).build().use { store ->
            store.create("gone", "res", "[1]")
            val snapshot = QuerySnapshot.begin(Instant.now())
            // Records a resource the database does not hold: the state deleting it leaves behind.
            snapshot.revisionFor("gone", "deleted", store.lookup("gone").database.beginResourceSession("res"))

            val pinned = SnapshotPinnedJsonDBCollection(store.lookup("gone"), snapshot)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.size() }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.getDocuments() }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.document }.statusCode)
            assertEquals(410, assertThrows(HttpException::class.java) { pinned.getDocument("deleted") }.statusCode)
            // The resource the database still holds is unaffected.
            assertEquals(1, pinned.getDocument("res")!!.trx.revisionNumber)
        }
    }

    private fun run(store: BasicJsonDBStore, query: String) {
        SirixQueryContext.createWithJsonStore(store).use { ctx ->
            SirixCompileChain.createWithJsonStore(store).use { chain -> Query(chain, query).execute(ctx) }
        }
    }
}
