package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.shredder.XmlShredder
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit

/**
 * A JSON and an XML resource, each with and without node hashes, with the same history of [REVISIONS] revisions, written through the
 * storage API. The container has node key 1 and one child in revision 1; each later revision adds
 * one child at the end, so revision `r` holds `r` children and its last one has node key `r + 1`.
 */
class RevisionHistoryFixture(directory: Path) {

    enum class Format(val contentType: String, val database: String, val hashType: HashType) {
        JSON("application/json", "json-history", HashType.NONE),
        JSON_HASHED("application/json", "json-hashed-history", HashType.ROLLING),
        XML("application/xml", "xml-history", HashType.NONE),
        XML_HASHED("application/xml", "xml-hashed-history", HashType.ROLLING);

        val isXml: Boolean get() = contentType == "application/xml"

        val path: String get() = "/$database/$RESOURCE"
    }

    /** `[revision - 1]`: the commit timestamp the resource recorded for that revision. */
    private val committed: Map<Format, List<Instant>> =
        Format.entries.associateWith { if (it.isXml) createXml(directory, it) else createJson(directory, it) }

    fun committed(format: Format, revision: Int): Instant = committed.getValue(format)[revision - 1]

    /** An instant at which [revision] was the most recent one, and just before the next commit. */
    fun before(format: Format, revision: Int): Instant = committed(format, revision + 1).minus(1, ChronoUnit.MICROS)

    /** Reads the number of children, and so the revision, from a body that serializes one revision. */
    fun childrenIn(format: Format, body: String): Int =
        if (format.isXml) Regex("<e[ />]").findAll(body).count() else body.count { it == '1' }

    private fun createJson(directory: Path, format: Format): List<Instant> {
        val path = DescendantCountRestSupport.database(directory, format.database)
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        return Databases.openJsonDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(format.hashType).build())
            database.beginResourceSession(RESOURCE).use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"))
                    repeat(REVISIONS - 1) {
                        trx.moveTo(CONTAINER)
                        trx.insertNumberValueAsLastChild(1)
                        trx.commit()
                    }
                }
                (1..REVISIONS).map { revision -> session.beginNodeReadOnlyTrx(revision).use { it.revisionTimestamp } }
            }
        }
    }

    private fun createXml(directory: Path, format: Format): List<Instant> {
        val path = DescendantCountRestSupport.database(directory, format.database)
        Databases.createXmlDatabase(DatabaseConfiguration(path))
        return Databases.openXmlDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(format.hashType).build())
            database.beginResourceSession(RESOURCE).use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><e/></r>"))
                    for (last in CONTAINER + 1 until CONTAINER + REVISIONS) {
                        trx.moveTo(last)
                        trx.insertElementAsRightSibling(QNm("e"))
                        trx.commit()
                    }
                }
                (1..REVISIONS).map { revision -> session.beginNodeReadOnlyTrx(revision).use { it.revisionTimestamp } }
            }
        }
    }

    companion object {
        const val RESOURCE = "doc"
        const val REVISIONS = 4
        const val CONTAINER = 1L
    }
}
