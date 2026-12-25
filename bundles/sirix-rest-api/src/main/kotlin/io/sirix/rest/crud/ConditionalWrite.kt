package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.ResourceConfiguration
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.WritePrecondition
import io.sirix.api.WritePrecondition.InsertionSide
import io.sirix.api.WritePrecondition.TargetKind
import io.sirix.exception.SirixPreconditionFailedException
import io.sirix.index.aggregate.DerivedIndexMaintainer
import io.sirix.settings.Fixed
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import java.nio.file.Files
import java.nio.file.Path

/**
 * The conditional-write token of REST-204/205 and the one place the REST handlers evaluate it.
 *
 * The token is `<incarnation-hex>.<revision>`: the resource's FMT-209 incarnation id as exactly 16
 * lowercase hexadecimal digits, a dot, and the revision as a non-negative decimal integer. It is a
 * strong entity tag and never carries a node hash, so it has the same form and the same meaning on
 * a resource with and without hashing. Whether it still holds is decided by the single conditional
 * check of the write transaction (JAPI-111, TXN-311); nothing here compares records.
 */
internal object ConditionalToken {
    private const val HEX = "0123456789abcdef"
    /** The incarnation id is written as exactly this many lowercase hexadecimal digits. */
    const val INCARNATION_DIGITS = 16

    /** Quotes, 16 hexadecimal digits, the dot and the ten digits of the largest revision. */
    private const val MAX_ENTITY_TAG_LENGTH = INCARNATION_DIGITS + 13

    /**
     * The entity tag of [revision] of the resource incarnation [incarnationId]: the token in the
     * quotes RFC 9110 gives a strong entity tag. One char array and one string per response.
     */
    fun entityTag(incarnationId: Long, revision: Int): String {
        require(revision >= 0) { "revision must not be negative: $revision" }
        val chars = CharArray(MAX_ENTITY_TAG_LENGTH)
        var length = 0
        chars[length++] = '"'
        var shift = 60
        while (shift >= 0) {
            chars[length++] = HEX[((incarnationId ushr shift) and 0xF).toInt()]
            shift -= 4
        }
        chars[length++] = '.'
        var divisor = 1_000_000_000
        while (divisor > 1 && revision / divisor == 0) {
            divisor /= 10
        }
        while (divisor > 0) {
            chars[length++] = '0' + (revision / divisor) % 10
            divisor /= 10
        }
        chars[length++] = '"'
        return String(chars, 0, length)
    }

    /** The entity tag of [revision] of the resource [config] describes. */
    fun entityTag(config: ResourceConfiguration, revision: Int): String = entityTag(config.incarnationId, revision)
}

/**
 * The precondition header of a mutating request: `If-Match`, or the legacy request `ETag` header
 * with the same meaning. It is a cursor over the members of the list: [next] moves to the following
 * member and exposes it through [kind], [incarnationId] and [revision], without allocating.
 *
 * Every member is validated when the header is read, before any member is evaluated: a malformed
 * member is a malformed request (400) even when another member of the list would match.
 */
internal class IfMatchHeader private constructor(private val value: String) {
    enum class Kind {
        /** `*`: satisfied exactly when the addressed target exists. */
        ANY,

        /** A weak entity tag: fails, because `If-Match` compares strongly (RFC 9110). */
        WEAK,

        /** A token: [incarnationId] and [revision] are set. */
        TOKEN
    }

    private var position = 0

    var kind = Kind.ANY
        private set

    var incarnationId = 0L
        private set

    var revision = 0
        private set

    /** Moves to the first member again. */
    fun rewind() {
        position = 0
    }

    /**
     * Whether a member is `*`, which an existing target satisfies on its own: a caller that already
     * knows the target exists can decide such a header without opening the resource at all, and
     * reaches the same verdict the evaluation below would reach, since the loop is satisfied by the
     * first member that holds. Every member was validated when the header was read, so re-walking
     * it cannot fail. Leaves the cursor before the first member.
     */
    fun acceptsAnyExistingTarget(): Boolean {
        var any = false
        while (next()) {
            if (kind == Kind.ANY) {
                any = true
                break
            }
        }
        rewind()
        return any
    }

    /**
     * Moves to the next member of the list.
     *
     * @return `false` when the list is exhausted
     * @throws IllegalArgumentException if the next member is not `*`, a weak tag or a token
     */
    fun next(): Boolean {
        var index = position
        val end = value.length
        // RFC 9110 lists: skip whitespace and the empty elements a sender may leave between commas.
        while (index < end && (isWhitespace(value[index]) || value[index] == ',')) {
            index++
        }
        if (index == end) {
            position = end
            return false
        }
        index = when {
            value[index] == '*' -> {
                kind = Kind.ANY
                index + 1
            }

            value.startsWith("W/\"", index) -> {
                kind = Kind.WEAK
                closingQuote(index + 3) + 1
            }

            value[index] == '"' -> {
                kind = Kind.TOKEN
                val close = closingQuote(index + 1)
                parseToken(index + 1, close)
                close + 1
            }

            else -> {
                kind = Kind.TOKEN
                var close = index
                while (close < end && value[close] != ',' && !isWhitespace(value[close])) {
                    close++
                }
                parseToken(index, close)
                close
            }
        }
        while (index < end && isWhitespace(value[index])) {
            index++
        }
        if (index < end && value[index] != ',') {
            throw malformed("unexpected content after an entity tag")
        }
        position = index
        return true
    }

    private fun closingQuote(from: Int): Int {
        val close = value.indexOf('"', from)
        if (close == -1) {
            throw malformed("an entity tag is missing its closing quote")
        }
        return close
    }

    /** Parses `<16 lowercase hex>.<decimal>` in `value[from, to)` into [incarnationId] and [revision]. */
    private fun parseToken(from: Int, to: Int) {
        // Within this member only: a dot further on belongs to a later member of the list.
        var separator = from
        while (separator < to && value[separator] != '.') {
            separator++
        }
        if (separator == to) {
            throw malformed(
                "a value without the '.' separator is the retired node-hash form, which is no longer a precondition"
            )
        }
        if (separator - from != INCARNATION_DIGITS) {
            throw malformed("the incarnation id must be exactly $INCARNATION_DIGITS lowercase hexadecimal digits")
        }
        var id = 0L
        for (index in from until separator) {
            val digit = when (val char = value[index]) {
                in '0'..'9' -> char - '0'
                in 'a'..'f' -> char - 'a' + 10
                else -> throw malformed(
                    "the incarnation id must be exactly $INCARNATION_DIGITS lowercase hexadecimal digits"
                )
            }
            id = (id shl 4) or digit.toLong()
        }
        if (separator + 1 == to) {
            throw malformed("the revision is missing")
        }
        var number = 0L
        for (index in separator + 1 until to) {
            val char = value[index]
            if (char !in '0'..'9') {
                throw malformed("the revision must be a non-negative decimal integer")
            }
            // A revision beyond the largest one a resource can hold is still a well-formed token: it
            // saturates and is then refused as lying after the head (412), not as malformed.
            number = minOf(number * 10 + (char - '0'), Int.MAX_VALUE.toLong())
        }
        incarnationId = id
        revision = number.toInt()
    }

    private fun malformed(reason: String) = IllegalArgumentException(
        "If-Match (or the legacy ETag request header) must be '*' or tokens of the form " +
            "<incarnation-hex>.<revision> as returned in a response ETag: $reason: '$value'"
    )

    companion object {
        private const val INCARNATION_DIGITS = ConditionalToken.INCARNATION_DIGITS

        private fun isWhitespace(char: Char) = char == ' ' || char == '\t'

        /**
         * Reads and validates the precondition header of [request]: `If-Match`, or the legacy
         * request `ETag` header REST-204 keeps as its alias on update and delete.
         *
         * @return the header positioned before its first member, or `null` when the request carries
         * neither `If-Match` nor the legacy `ETag` header
         * @throws IllegalArgumentException (400) if a member is malformed or the header has no member
         */
        fun of(request: HttpServerRequest): IfMatchHeader? =
            read(request.getHeader(HttpHeaders.IF_MATCH) ?: request.getHeader(HttpHeaders.ETAG))

        /**
         * Reads and validates `If-Match` alone, in the same grammar. The create-or-replace route
         * never read the legacy request `ETag` header as a precondition, so reading it there now
         * would refuse requests that are correct under the published contract (REST-217).
         *
         * @return the header positioned before its first member, or `null` without `If-Match`
         * @throws IllegalArgumentException (400) if a member is malformed or the header has no member
         */
        fun ofIfMatch(request: HttpServerRequest): IfMatchHeader? = read(request.getHeader(HttpHeaders.IF_MATCH))

        private fun read(value: String?): IfMatchHeader? {
            if (value == null) {
                return null
            }
            val header = IfMatchHeader(value)
            if (!header.next()) {
                throw header.malformed("the header is empty")
            }
            while (header.next()) {
                // Reading a member validates it.
            }
            header.rewind()
            return header
        }
    }
}

/**
 * What a mutating request addresses, in the terms of TXN-311: the subtree of a node (update in
 * place, replace, delete), an insertion point, or the whole resource when the request names the
 * document root or no node at all (REST-212).
 */
internal class WriteTarget private constructor(
    private val kind: TargetKind,
    private val parentKey: Long,
    private val nodeKey: Long,
    private val side: InsertionSide?
) {
    /**
     * The precondition a token with [incarnationId] and [revision] states about this target, or
     * `null` when the request addressed a key that names no node: a node key is never negative, so
     * no revision of the resource holds such a target and no token can state anything about it.
     */
    fun precondition(incarnationId: Long, revision: Int): WritePrecondition? = when (kind) {
        TargetKind.SUBTREE ->
            if (nodeKey < 0) null else WritePrecondition.subtreeUnchanged(incarnationId, revision, nodeKey)

        // The anchor is the only key a request supplies: an insertion point's parent is either the
        // anchor itself or the parent a cursor read for it, so an anchor that names a node makes
        // both keys name one.
        TargetKind.INSERTION_POINT -> if (nodeKey < 0) {
            null
        } else {
            WritePrecondition.insertionPointUnchanged(incarnationId, revision, parentKey, nodeKey, side!!)
        }

        TargetKind.RESOURCE -> WritePrecondition.resourceUnchanged(incarnationId, revision)
    }

    /** Whether the addressed target exists at the head [cursor] reads, which is what `*` asks. */
    fun exists(cursor: NodeCursor): Boolean = when (kind) {
        TargetKind.SUBTREE -> cursor.hasNode(nodeKey)
        TargetKind.INSERTION_POINT -> cursor.hasNode(parentKey) && cursor.hasNode(nodeKey)
        TargetKind.RESOURCE -> true
    }

    companion object {
        /** The whole document root, or a request with no single node target. */
        val RESOURCE = WriteTarget(TargetKind.RESOURCE, -1, -1, null)

        private val DOCUMENT_ROOT = Fixed.DOCUMENT_NODE_KEY.standardProperty

        /** The subtree of [nodeKey]; the document root is the whole resource. */
        fun subtree(nodeKey: Long): WriteTarget =
            if (nodeKey == DOCUMENT_ROOT) RESOURCE else WriteTarget(TargetKind.SUBTREE, -1, nodeKey, null)

        /** The first-child position of [nodeKey]; under the document root it is the whole resource. */
        fun firstChildOf(nodeKey: Long): WriteTarget = if (nodeKey == DOCUMENT_ROOT) {
            RESOURCE
        } else {
            WriteTarget(TargetKind.INSERTION_POINT, nodeKey, nodeKey, InsertionSide.FIRST_CHILD)
        }

        /**
         * The position directly beside [nodeKey] on [side], read from the head [cursor] is on: the
         * parent is the one the anchor has now, so an anchor that moved since the token is found by
         * its own stamp. An anchor that no longer exists is addressed as its subtree, which the
         * check then refuses as absent; the document root has no siblings and is the whole resource.
         */
        fun siblingOf(cursor: NodeCursor, nodeKey: Long, side: InsertionSide): WriteTarget {
            if (nodeKey == DOCUMENT_ROOT) {
                return RESOURCE
            }
            val current = cursor.nodeKey
            if (!cursor.moveTo(nodeKey)) {
                return subtree(nodeKey)
            }
            val parentKey = cursor.parentKey
            cursor.moveTo(current)
            return WriteTarget(TargetKind.INSERTION_POINT, parentKey, nodeKey, side)
        }
    }
}

/**
 * A conditional write was refused: 412 Precondition Failed for a precondition that does not hold,
 * 428 Precondition Required for a missing one on a resource that requires it (REST-211). When the
 * request identifies one resource with a surviving head, [currentEntityTag] is that head's token and
 * the failure mapping returns it in the `ETag` response header, so the client can re-read exactly
 * that revision and retry.
 */
class PreconditionFailureException(val statusCode: Int, message: String, val currentEntityTag: String?) :
    RuntimeException(message)

/** The 412 of a check that a query function made for the items it was given, not for a request header. */
internal fun preconditionFailureOf(failure: SirixPreconditionFailedException) = PreconditionFailureException(
    HttpResponseStatus.PRECONDITION_FAILED.code(),
    failure.message ?: "Precondition failed",
    ConditionalToken.entityTag(failure.currentIncarnationId, failure.headRevision)
)

/**
 * Evaluates the request's precondition for [target] on [wtx], which must already be the admitted
 * writer of the resource and must not have mutated yet (REST-204): after authorization and writer
 * admission, before any mutation. The single writer rules out a commit between this check and the
 * mutation that follows on the same transaction.
 *
 * Hot path of every conditional write: the header is parsed in place, a list member costs one
 * [WritePrecondition], and the check itself is the core's, bounded by the target (TXN-311). No
 * reflection, no extra lock, and no exception unless the request is refused.
 *
 * @throws IllegalArgumentException (400) if the header is malformed
 * @throws PreconditionFailureException 412 if no member of the header holds, 428 if the resource
 * requires a precondition and the request carries none; nothing is committed in either case
 */
internal fun <W> checkWritePrecondition(request: HttpServerRequest, wtx: W, target: WriteTarget)
    where W : NodeTrx, W : NodeCursor = checkWritePrecondition(request, wtx, wtx, target)

/**
 * The same check for a caller that holds the writer as a [NodeTrx] and its [cursor] separately; both
 * are the one admitted writer.
 */
internal fun checkWritePrecondition(request: HttpServerRequest, wtx: NodeTrx, cursor: NodeCursor, target: WriteTarget) =
    checkWritePrecondition(IfMatchHeader.of(request), wtx, cursor, target)

/**
 * The same check for a caller that has already read the request's precondition [header], because
 * its route reads a different set of headers: the create-or-replace route of REST-217, whose
 * `If-Match` is the token and whose legacy request `ETag` header is none.
 */
internal fun checkWritePrecondition(header: IfMatchHeader?, wtx: NodeTrx, cursor: NodeCursor, target: WriteTarget) {
    val config = wtx.resourceSession.resourceConfig
    if (header == null) {
        if (config.requiresPreconditions()) {
            throw missingPreconditionFailure(config, wtx.revisionNumber - 1)
        }
        return
    }
    var refusal = ""
    while (header.next()) {
        when (header.kind) {
            IfMatchHeader.Kind.ANY -> {
                if (target.exists(cursor)) {
                    return
                }
                refusal = "If-Match: * requires the addressed target to exist, and it does not."
            }

            IfMatchHeader.Kind.WEAK ->
                refusal = "If-Match compares strongly: a weak entity tag (W/) never matches."

            IfMatchHeader.Kind.TOKEN -> {
                val precondition = target.precondition(header.incarnationId, header.revision)
                if (precondition == null) {
                    refusal = "A node key below zero names no node, so the addressed target does not exist."
                } else {
                    try {
                        wtx.checkPrecondition(precondition)
                        return
                    } catch (failure: SirixPreconditionFailedException) {
                        // The engine's constructor builds the message, so it is never absent.
                        refusal = failure.message!!
                    }
                }
            }
        }
    }
    throw PreconditionFailureException(
        HttpResponseStatus.PRECONDITION_FAILED.code(),
        refusal,
        currentEntityTag(config, wtx)
    )
}

/** The token of the head [wtx] is based on: the writer appends at the head, so it writes head + 1. */
private fun currentEntityTag(config: ResourceConfiguration, wtx: NodeTrx): String =
    ConditionalToken.entityTag(config, wtx.revisionNumber - 1)

/**
 * REST-211 and CONF-109: the 428 of a resource that persists `requirePreconditions` and was asked to
 * mutate without one. [headRevision] is the head the refusal names, so the client re-reads exactly
 * that revision and retries with its token.
 *
 * The one place this refusal is built, for a caller holding the resource's writer and for one that
 * only read its settings and its head.
 */
internal fun missingPreconditionFailure(config: ResourceConfiguration, headRevision: Int) =
    PreconditionFailureException(
        HttpResponseStatus.PRECONDITION_REQUIRED.code(),
        "This resource requires a precondition on every mutating request: send If-Match with the " +
            "token of the ETag response header.",
        ConditionalToken.entityTag(config, headRevision)
    )

/**
 * The state a conditional replacement found on the resource it would destroy: the incarnation id and
 * the head revision its token was evaluated against (REST-217). The publish requires both again, so
 * a commit that lands on that resource while the new content is staged is refused rather than
 * discarded (TXN-405).
 */
internal class ReplacedResourceState(val incarnationId: Long, val headRevision: Int)

/**
 * Whether the request states the precondition a route evaluates as the token: `If-Match`, or the
 * legacy request `ETag`. `If-None-Match` is not one of them — only the create-or-replace route of
 * REST-217 reads it, and it is an expectation about existence rather than about a head.
 */
internal fun hasPreconditionHeader(request: HttpServerRequest): Boolean =
    request.getHeader(HttpHeaders.IF_MATCH) != null || request.getHeader(HttpHeaders.ETAG) != null

/**
 * REST-212: a request that addresses no single resource can bind a precondition to none, so a
 * supplied one is a malformed request (400) rather than a header that is read and then ignored —
 * the treatment the database-wide query route already gives it. `If-None-Match` is refused here
 * too, for the same reason: a route that replaces resources it does not name can bind the
 * create-only precondition of REST-217 to none of them either.
 *
 * @throws IllegalArgumentException (400) if the request carries `If-Match`, `If-None-Match` or the
 *     legacy `ETag`
 */
internal fun requireNoPreconditionHeader(request: HttpServerRequest, target: String) {
    if (hasPreconditionHeader(request) || request.getHeader(HttpHeaders.IF_NONE_MATCH) != null) {
        throw IllegalArgumentException(
            "If-Match, If-None-Match (or the legacy ETag request header) state a precondition about one " +
                "resource, and $target addresses none. Send it on a request that names the resource it is about."
        )
    }
}

/**
 * The persisted settings of [resource] of the database at [database] when they require a
 * precondition on every mutating request (CONF-109), and `null` otherwise.
 *
 * Read from the settings file rather than from a session, so it also holds for a resource no
 * session is open on: a name about to be created has no persisted policy yet.
 */
internal fun strictResourceConfig(database: Path, resource: String): ResourceConfiguration? {
    val directory = resourceDirectory(database, resource)
    if (!Files.exists(directory.resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.path))) {
        return null
    }
    val config = ResourceConfiguration.deserialize(directory)
    return if (config.requiresPreconditions()) config else null
}

/** The directory holding the settings and the data of [resource] of the database at [database]. */
internal fun resourceDirectory(database: Path, resource: String): Path =
    database.resolve(DatabaseConfiguration.DatabasePaths.DATA.file).resolve(resource)

/**
 * The first resource of the database at [database] whose persisted settings require a precondition
 * on every mutating request, and `null` when none does. Hidden derived-index resources are the
 * engine's own maintenance and carry no token (CONF-109).
 */
internal fun strictResourceOfDatabase(database: Path): ResourceConfiguration? {
    // A database being created has no resource directory yet, and then there is nothing to list.
    val resources = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.file).toFile().list() ?: return null
    for (resource in resources) {
        if (DerivedIndexMaintainer.isDerivedResourceName(resource)) {
            continue
        }
        val config = strictResourceConfig(database, resource)
        if (config != null) {
            return config
        }
    }
    return null
}

/**
 * REST-204 and CONF-109: refuse, before any effect, a request that removes the database at
 * [database] while one of its resources requires a precondition on every mutating request. Such a
 * request addresses no single resource, so it can carry no token and the refusal names none
 * (REST-211); the resource has to be deleted with its own token first.
 *
 * @throws PreconditionFailureException 428, leaving every database untouched
 */
internal fun requireNoStrictResource(database: Path) {
    val config = strictResourceOfDatabase(database) ?: return
    throw PreconditionFailureException(
        HttpResponseStatus.PRECONDITION_REQUIRED.code(),
        "Resource '${config.name}' of database '${database.fileName}' requires a precondition on every " +
            "mutating request, and this request carries none. A delete of the whole database addresses no " +
            "single resource, so it cannot carry one: delete that resource with If-Match first.",
        null
    )
}

/**
 * REST-217 and CONF-109: refuse, before anything is created or imported, an upload of
 * `POST /{database}` that would replace [resource] of the database at [database] while that
 * resource requires a precondition on every mutating request. An upload names no precondition, so
 * the refusal names none either: the resource has to be replaced with `PUT` and its token.
 *
 * @throws PreconditionFailureException 428, leaving the database and every resource untouched
 */
internal fun requireNoStrictReplacement(database: Path, resource: String) {
    val config = strictResourceConfig(database, resource) ?: return
    throw PreconditionFailureException(
        HttpResponseStatus.PRECONDITION_REQUIRED.code(),
        "Resource '${config.name}' of database '${database.fileName}' requires a precondition on every " +
            "mutating request, and this upload carries none. An upload states no precondition: replace " +
            "that resource with PUT and If-Match.",
        null
    )
}
