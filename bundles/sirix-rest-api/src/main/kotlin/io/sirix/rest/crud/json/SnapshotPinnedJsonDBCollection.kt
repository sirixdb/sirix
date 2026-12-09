package io.sirix.rest.crud.json

import io.brackit.query.jdm.Stream
import io.brackit.query.node.stream.ArrayStream
import io.sirix.query.json.JsonDBCollection
import io.sirix.query.json.JsonDBItem
import io.sirix.rest.crud.QuerySnapshot
import io.vertx.ext.web.handler.HttpException

/**
 * A [JsonDBCollection] decorator that resolves every implicit revision selection through a
 * [QuerySnapshot] (REST-403): `jn:doc` without a revision (or with `-1`), the single-resource
 * document and the document sequence read the revision the snapshot pins instead of the most recent
 * one. Explicit revisions and points in time pass through unchanged.
 */
class SnapshotPinnedJsonDBCollection(
    private val wrapped: JsonDBCollection,
    private val snapshot: QuerySnapshot
) : JsonDBCollection by wrapped {

    private val databaseName: String = wrapped.getName()

    override fun getDocument(name: String, revision: Int): JsonDBItem? =
        if (revision == -1) pinnedDocument(name) else wrapped.getDocument(name, revision)

    override fun getDocument(name: String): JsonDBItem? = pinnedDocument(name)

    override fun getDocument(revision: Int): JsonDBItem? {
        if (revision != -1) {
            return wrapped.getDocument(revision)
        }
        // Not exactly one resource: the undecorated collection refuses, as without a snapshot.
        val resource = singleResourceName() ?: return wrapped.getDocument(revision)
        return pinnedDocument(resource)
    }

    override fun getDocument(): JsonDBItem? = getDocument(-1)

    override fun getDocuments(): Stream<out JsonDBItem> {
        val resources = wrapped.getDatabase().listResources()
        val documents = ArrayList<JsonDBItem>(resources.size)
        for (resource in resources) {
            val document = pinnedDocument(resource.fileName.toString())
            if (document != null) {
                documents.add(document)
            }
        }
        return ArrayStream(documents.toTypedArray())
    }

    private fun singleResourceName(): String? {
        val resources = wrapped.getDatabase().listResources()
        return if (resources.size == 1) resources[0].fileName.toString() else null
    }

    private fun pinnedDocument(resource: String): JsonDBItem? {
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
