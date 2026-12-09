package io.sirix.rest.crud.xml

import io.brackit.query.atomic.IntNumeric
import io.brackit.query.jdm.Item
import io.brackit.query.jdm.Iter
import io.brackit.query.jdm.Stream
import io.brackit.query.node.stream.ArrayStream
import io.brackit.query.sequence.ItemSequence
import io.sirix.query.node.XmlDBCollection
import io.sirix.query.node.XmlDBNode
import io.sirix.rest.crud.QuerySnapshot
import io.vertx.ext.web.handler.HttpException

/**
 * An [XmlDBCollection] decorator that resolves every implicit revision selection through a
 * [QuerySnapshot] (REST-403): `xn:doc` without a revision (or with `-1`), the single-resource
 * document and the document sequence read the revision the snapshot pins instead of the most recent
 * one. Explicit revisions and points in time pass through unchanged.
 */
class SnapshotPinnedXmlDBCollection(
    private val wrapped: XmlDBCollection,
    private val snapshot: QuerySnapshot
) : XmlDBCollection by wrapped {

    private val databaseName: String = wrapped.getName()

    private val pinnedDocuments: Array<XmlDBNode> by lazy { openPinnedDocuments() }

    private val pinnedSequence: ItemSequence by lazy { ItemSequence(*pinnedDocuments) }

    override fun getDocument(name: String, revision: Int): XmlDBNode =
        if (revision == -1) pinnedDocument(name) else wrapped.getDocument(name, revision)

    override fun getDocument(name: String): XmlDBNode = pinnedDocument(name)

    override fun getDocument(revision: Int): XmlDBNode {
        if (revision != -1) {
            return wrapped.getDocument(revision)
        }
        // Not exactly one resource: the undecorated collection refuses, as without a snapshot.
        val resource = singleResourceName() ?: return wrapped.getDocument(revision)
        return pinnedDocument(resource)
    }

    override fun getDocument(): XmlDBNode = getDocument(-1)

    override fun getDocuments(): Stream<XmlDBNode> = ArrayStream(pinnedDocuments)

    // A collection is also the sequence of its documents: `jn:collection` / `xn:collection` answer
    // the collection itself. Interface delegation would forward these members to the decorated
    // collection, which iterates its own, unpinned documents, so they answer the pinned documents.
    // A function result is never used as a tuple or an expression, so the Tuple and Expr members
    // stay delegated. The pinned documents are opened once per decorator, that is per request.
    override fun iterate(): Iter = pinnedSequence.iterate()

    override fun size(): IntNumeric = pinnedSequence.size()

    override fun get(position: IntNumeric): Item? = pinnedSequence.get(position)

    override fun booleanValue(): Boolean = pinnedSequence.booleanValue()

    private fun openPinnedDocuments(): Array<XmlDBNode> {
        val resources = wrapped.getDatabase().listResources()
        return Array(resources.size) { index -> pinnedDocument(resources[index].fileName.toString()) }
    }

    private fun singleResourceName(): String? {
        val resources = wrapped.getDatabase().listResources()
        return if (resources.size == 1) resources[0].fileName.toString() else null
    }

    private fun pinnedDocument(resource: String): XmlDBNode {
        val database = wrapped.getDatabase()
        if (snapshot.records(databaseName, resource) && !database.existsResource(resource)) {
            throw HttpException(410, "Snapshot is gone: resource '$databaseName/$resource' no longer exists")
        }
        val revision = snapshot.revisionFor(databaseName, resource, database.beginResourceSession(resource))
        return QuerySnapshot.openPinned { wrapped.getDocument(resource, revision) }
    }

    // Interface delegation does not forward Object methods; keep the decorated collection's identity.
    override fun equals(other: Any?): Boolean = wrapped == other

    override fun hashCode(): Int = wrapped.hashCode()

    override fun toString(): String = wrapped.toString()
}
