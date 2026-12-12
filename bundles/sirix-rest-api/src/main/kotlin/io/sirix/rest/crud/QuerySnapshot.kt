package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.sirix.exception.SirixRevisionPrunedException
import io.sirix.exception.SirixUsageException
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import java.nio.charset.StandardCharsets
import java.nio.file.InvalidPathException
import java.time.Instant
import java.time.format.DateTimeParseException
import java.time.temporal.ChronoUnit
import java.util.Base64
import java.util.IdentityHashMap
import java.util.TreeMap

/**
 * The revisions one paged query reads (REST-402, REST-403): a stateless, revision-pinned snapshot.
 *
 * Revisions are immutable, so a snapshot needs no server-held cursor: it is plain data that names
 * the instant the first page began and, for every resource whose revision a request selected
 * implicitly, the revision it selected and the resource's incarnation id. The client sends the
 * token back with the next window and every implicit selection resolves to the recorded revision
 * again, whatever was committed in between. A resource first selected on a later page resolves to
 * the revision valid at the snapshot instant.
 *
 * One instance serves one request; resolution is synchronized because a query may open documents
 * from more than one thread.
 */
class QuerySnapshot private constructor(
    /** The instant the snapshot's first request began, at microsecond precision. */
    val instant: Instant,
    /** `true` when the request continues a snapshot received as a token. */
    private val continued: Boolean,
    /** database -> resource -> pin; sorted so the encoding is a function of the content. */
    private val pins: TreeMap<String, TreeMap<String, Pin>>
) {

    private class Pin(val revision: Int, val incarnationId: Long)

    /**
     * The recorded resources this request has found on disk, per database. One instance serves one
     * request, so a name verified here needs no second look for that request.
     */
    private val verifiedResources = TreeMap<String, MutableSet<String>>()

    /**
     * The database name of every resource configuration this request has resolved a revision for.
     *
     * An open resource lies in one directory for the lifetime of its session, so the walk to that
     * directory is work this request does once per configuration: resolution itself is a per-row
     * path under a token, and must do none of it.
     */
    private val databaseNames = IdentityHashMap<ResourceConfiguration, String>()

    /**
     * The revision an implicit selection of [session]'s resource reads (REST-403), recorded for the
     * response token.
     *
     * A pin names its target as the engine opened it: the resource by its own name, its database by
     * the directory the resource lies in. Every spelling a query accepts therefore records and
     * resolves one pin, and the token this server issues is one it decodes again.
     *
     * @throws HttpException 410 if the recorded resource was replaced (another incarnation id), 400
     *   if the recorded revision does not exist
     */
    @Synchronized
    fun revisionFor(session: ResourceSession<*, *>): Int {
        val resourceConfig = session.resourceConfig
        val databaseKey = databaseNames.getOrPut(resourceConfig) { databaseNameOf(resourceConfig) }
        val resource = resourceConfig.name
        val mostRecent = session.mostRecentRevisionNumber
        val incarnationId = resourceConfig.incarnationId
        val pin = pins[databaseKey]?.get(resource)
        if (pin != null) {
            if (pin.incarnationId != incarnationId) {
                throw HttpException(
                    410,
                    "Snapshot is gone: resource '$databaseKey/$resource' was replaced since the snapshot"
                )
            }
            if (pin.revision > mostRecent) {
                throw HttpException(
                    400,
                    "Snapshot names revision ${pin.revision} of '$databaseKey/$resource', which does not exist"
                )
            }
            return pin.revision
        }
        val revision = if (continued) session.getRevisionNumber(instant, mostRecent) else mostRecent
        pins.getOrPut(databaseKey) { TreeMap() }[resource] = Pin(revision, incarnationId)
        return revision
    }

    /**
     * Refuses a request whose snapshot records [database], which this request did not find
     * (REST-403).
     *
     * There is no database to take the recorded name from, so the name the request carries is
     * resolved to it; a name with no canonical form (CONF-105) names no database of this server's
     * location and so no pin, and its absence is answered as without a token.
     *
     * @throws HttpException 410 if the snapshot records the database
     */
    @Synchronized
    fun requireRecordedDatabaseExists(database: String, exists: Boolean) {
        if (exists) {
            return
        }
        val databaseKey = recordedDatabaseKey(database) ?: return
        if (pins.containsKey(databaseKey)) {
            throw HttpException(410, "Snapshot is gone: database '$databaseKey' no longer exists")
        }
    }

    /**
     * Refuses a request whose snapshot records a resource of the [open] database that is gone
     * (REST-403), before anything opens it.
     *
     * A query looks the same database up once per selection, so each recorded resource is checked
     * against the file system once for this request; a resource first recorded by a later
     * [revisionFor] is checked by the next lookup that covers it.
     *
     * @throws HttpException 410 if a recorded resource no longer exists
     */
    @Synchronized
    fun requireRecordedResourcesExist(open: Database<*>) {
        val databaseKey = open.databaseConfig.databaseName
        val recorded = pins[databaseKey]?.keys ?: return
        val verified = verifiedResources.getOrPut(databaseKey) { HashSet() }
        for (resource in recorded) {
            if (resource in verified) {
                continue
            }
            if (!open.existsResource(resource)) {
                throw HttpException(410, "Snapshot is gone: resource '$databaseKey/$resource' no longer exists")
            }
            verified.add(resource)
        }
    }

    /** The opaque token naming this snapshot (REST-402): unpadded base64url of a sorted JSON object. */
    @Synchronized
    fun encode(): String {
        val databases = JsonObject()
        for ((database, resources) in pins) {
            val encodedResources = JsonObject()
            for ((resource, pin) in resources) {
                encodedResources.put(
                    resource,
                    JsonObject()
                        .put(REVISION_FIELD, pin.revision)
                        .put(INCARNATION_FIELD, ResourceConfiguration.formatIncarnationId(pin.incarnationId))
                )
            }
            databases.put(database, encodedResources)
        }
        val json = JsonObject()
            .put(VERSION_FIELD, VERSION)
            .put(INSTANT_FIELD, instant.toString())
            .put(RESOURCES_FIELD, databases)
            .encode()
        return Base64.getUrlEncoder().withoutPadding().encodeToString(json.toByteArray(StandardCharsets.UTF_8))
    }

    companion object {
        /** Request parameter (query string or JSON body field) carrying a token. */
        const val PARAMETER = "snapshot"

        /** Response header carrying the token. */
        const val SNAPSHOT_HEADER = "Sirix-Snapshot"

        /** Response header telling whether the result sequence continues after the window (REST-401). */
        const val MORE_HEADER = "Sirix-Result-More"

        private const val VERSION = 1
        private const val VERSION_FIELD = "v"
        private const val INSTANT_FIELD = "t"
        private const val RESOURCES_FIELD = "r"
        private const val REVISION_FIELD = "n"
        private const val INCARNATION_FIELD = "i"
        private const val INCARNATION_ID_LENGTH = 16

        /** A new snapshot whose first request began at [now]. */
        fun begin(now: Instant): QuerySnapshot = QuerySnapshot(now.truncatedTo(ChronoUnit.MICROS), false, TreeMap())

        /**
         * Decodes a token this server issued.
         *
         * @throws HttpException 400 if [token] is not such a token
         */
        fun decode(token: String): QuerySnapshot {
            try {
                val json = JsonObject(String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8))
                if (json.getValue(VERSION_FIELD) != VERSION || json.size() != 3) {
                    throw malformed()
                }
                val instant = Instant.parse(json.getString(INSTANT_FIELD) ?: throw malformed())
                if (instant != instant.truncatedTo(ChronoUnit.MICROS)) {
                    throw malformed()
                }
                val pins = TreeMap<String, TreeMap<String, Pin>>()
                val databases = json.getJsonObject(RESOURCES_FIELD) ?: throw malformed()
                for (database in databases.fieldNames()) {
                    requireAddressableName(database)
                    val resources = databases.getJsonObject(database) ?: throw malformed()
                    if (resources.isEmpty) {
                        throw malformed()
                    }
                    val decoded = TreeMap<String, Pin>()
                    for (resource in resources.fieldNames()) {
                        requireAddressableName(resource)
                        decoded[resource] = decodePin(resources.getJsonObject(resource) ?: throw malformed())
                    }
                    pins[database] = decoded
                }
                return QuerySnapshot(instant, true, pins)
            } catch (e: IllegalArgumentException) {
                // Base64 alphabet violations and names that are no path of this file system.
                throw malformed()
            } catch (e: DecodeException) {
                throw malformed()
            } catch (e: ClassCastException) {
                // A field of the wrong JSON type.
                throw malformed()
            } catch (e: DateTimeParseException) {
                throw malformed()
            }
        }

        /**
         * The name a pin of an open resource's database is keyed by: the directory the engine
         * opened the resource in, whatever spelling the request used. The layout is
         * `<database>/<data>/<resource>`, as `SirixVectorizedExecutor` reads it.
         */
        private fun databaseNameOf(resourceConfig: ResourceConfiguration): String =
            resourceConfig.resource.parent.parent.fileName.toString()

        /**
         * The pin key [name] can name where no open database answers it: its canonical form
         * (CONF-105), which is the directory name a pin records; `null` for a name that normalizes
         * to no single relative name, which names no database of this server's location.
         */
        private fun recordedDatabaseKey(name: String): String? =
            try {
                ResourceConfiguration.canonicalResourceName(name)
            } catch (e: SirixUsageException) {
                null
            } catch (e: InvalidPathException) {
                null
            }

        /**
         * Refuses a database or resource name no request can address (CONF-105): a name this server
         * recorded is the canonical single relative name of a database directory or of a resource
         * in one, and only the recorded name itself is ever looked up, so a name whose canonical
         * form differs names nothing either.
         */
        private fun requireAddressableName(name: String) {
            val canonical = try {
                ResourceConfiguration.canonicalResourceName(name)
            } catch (e: SirixUsageException) {
                throw malformed()
            }
            if (canonical != name) {
                throw malformed()
            }
        }

        private fun decodePin(pin: JsonObject): Pin {
            val revision = pin.getValue(REVISION_FIELD)
            val incarnationId = pin.getString(INCARNATION_FIELD)
            if (pin.size() != 2 || revision !is Int || revision < 0 || incarnationId == null ||
                incarnationId.length != INCARNATION_ID_LENGTH
            ) {
                throw malformed()
            }
            return Pin(revision, decodeIncarnationId(incarnationId))
        }

        /**
         * The 16 lowercase hex digits [ResourceConfiguration.formatIncarnationId] writes, as the id's
         * 64 bits; any other character makes the token malformed. One pass both checks and decodes.
         */
        private fun decodeIncarnationId(digits: String): Long {
            var id = 0L
            for (digit in digits) {
                val value = when (digit) {
                    in '0'..'9' -> digit - '0'
                    in 'a'..'f' -> digit - 'a' + 10
                    else -> throw malformed()
                }
                id = (id shl 4) or value.toLong()
            }
            return id
        }

        private fun malformed() = HttpException(400, "Malformed snapshot token")

        /**
         * The token a query request carries (REST-402): the `snapshot` query parameter first, then
         * the JSON body field, as `query` and `commitMessage` are read.
         *
         * @throws HttpException 400 if the body field is not a string
         */
        fun tokenOf(ctx: RoutingContext, jsonBody: JsonObject?): String? =
            ctx.queryParam(PARAMETER).firstOrNull() ?: jsonBody?.getValue(PARAMETER)?.let {
                it as? String ?: throw malformed()
            }

        /**
         * The snapshot of a query request: the one [token] names, or a new one when the request is
         * [paged] and carries no token. An unpaged request has none - a token without a result
         * window is refused before this (REST-403), so [token] implies [paged].
         *
         * @throws HttpException 400 if [token] is not a token this server issued
         */
        fun fromRequest(token: String?, paged: Boolean): QuerySnapshot? = when {
            !paged -> null
            token == null -> begin(Instant.now())
            else -> decode(token)
        }

        /**
         * Runs [open], which opens revisions a snapshot may pin, and answers 410 if retention pruned
         * one of them (REST-403).
         *
         * A request under a token reads pinned revisions and the ones it names explicitly, and the
         * failure does not say which of the two is gone - so the message must not claim the snapshot
         * pinned it. Starting a new snapshot recovers a pruned pin; an explicitly named revision
         * stays pruned, as it is without a token.
         */
        fun <T> openPinned(open: () -> T): T {
            try {
                return open()
            } catch (e: RuntimeException) {
                if (generateSequence<Throwable>(e) { it.cause }.any { it is SirixRevisionPrunedException }) {
                    throw HttpException(
                        410,
                        "A revision this request reads was pruned; if the snapshot pinned it, start a new snapshot",
                        e
                    )
                }
                throw e
            }
        }
    }
}
