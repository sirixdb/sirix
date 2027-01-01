package io.sirix.rest

import io.sirix.exception.UnstorableValueException
import io.brackit.query.QueryException
import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.exception.SecondRootElementException
import io.sirix.exception.SirixCorruptionException
import io.sirix.exception.SirixRevisionPrunedException
import io.sirix.rest.crud.PreconditionFailureException
import io.sirix.rest.crud.revisionConflictIn
import io.vertx.core.Handler
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerResponse
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.io.CharConversionException
import java.io.IOException
import java.nio.charset.CharacterCodingException
import javax.xml.stream.XMLStreamException
import kotlin.coroutines.cancellation.CancellationException

/**
 * Request-scoped failure plumbing shared by every route of [SirixVerticle] — extracted so the
 * coroutine bridge and the failure-to-HTTP mapping are testable as the exact production units.
 */
private val logger = LoggerFactory.getLogger(SirixVerticle::class.java)

/**
 * Bridges a suspending handler onto a route, routing EVERY failure of the request body — checked,
 * unchecked, and [java.lang.Error] alike — into the router's failure handler so the client gets a
 * clean status code and the worker/event-loop threads are never killed or poisoned.
 *
 * `catch (e: Exception)` used to let an [AssertionError] thrown during a request (e.g. inside a
 * serializer on an executeBlocking worker, rethrown here by `coAwait`) escape to the event-loop
 * thread's uncaught handler: the stack went to stderr and the request hung until the client
 * timeout instead of becoming a 500.
 *
 * [VirtualMachineError]s (OutOfMemoryError & friends) are NOT swallowed: the request is failed
 * best-effort (cheap — it only schedules the failure handler), then the error is rethrown so the
 * platform-level uncaught handling and any crash-on-OOM policy still see it.
 */
internal fun Route.coroutineHandler(scope: CoroutineScope, fn: suspend (RoutingContext) -> Unit): Route {
    return handler { ctx ->
        scope.launch(ctx.vertx().dispatcher()) {
            try {
                fn(ctx)
            } catch (t: Throwable) {
                if (t is VirtualMachineError) {
                    runCatching { ctx.fail(t) }
                    throw t
                }
                ctx.fail(t)
            }
        }
    }
}

/**
 * The router-wide failure handler: logs full details server-side and maps the failure to a safe
 * client response (no internal details). [Throwable]s without a dedicated mapping — including
 * [java.lang.Error]s — become a generic 500.
 */
internal fun routerFailureHandler(): Handler<RoutingContext> = Handler { failureRoutingContext ->
    val statusCode = failureRoutingContext.statusCode()
    val failure = failureRoutingContext.failure()
    val request = failureRoutingContext.request()

    // Log full details server-side (stack traces never sent to client)
    if (failure != null) {
        if (failure is CancellationException) {
            logger.debug(
                "Request cancelled (shutdown): {} {} (statusCode={})",
                request.method(),
                request.uri(),
                statusCode
            )
        } else {
            logger.error(
                "Request failed: {} {} (statusCode={})",
                request.method(),
                request.uri(),
                statusCode,
                failure
            )
        }
    } else {
        logger.error(
            "Request failed: {} {} (statusCode={}, no exception)",
            request.method(),
            request.uri(),
            statusCode
        )
    }

    // Vert.x's RoutingContext.fail(Throwable) stamps statusCode 500 BEFORE this handler runs
    // (only HttpException carries its own code), so a blanket "statusCode > 0 wins" rule made
    // the type-based client-error branches below unreachable and every QueryException /
    // IllegalArgumentException surfaced as a 500. An explicit non-500 code still wins.
    val httpFailure = generateSequence(failure) { it.cause }.filterIsInstance<HttpException>().firstOrNull()
    // REST-209 / TXN-705: a commit whose durability is unknown is found anywhere in the cause chain
    // and outranks every other mapping. Wrapped in a query error it would otherwise answer 400,
    // which a client reads as "nothing happened", and an explicit status of a handler must not
    // hide it either: the revision may or may not exist.
    val unknownOutcome = CommitOutcomeUnknownException.findIn(failure)
    if (unknownOutcome != null) {
        endWithErrorResponse(
            failureRoutingContext.response(),
            HttpResponseStatus.INTERNAL_SERVER_ERROR.code(),
            if (unknownOutcome.isRefusal) COMMIT_OUTCOME_REFUSED_MESSAGE else COMMIT_OUTCOME_UNKNOWN_MESSAGE,
            JsonObject()
                .put("commitOutcome", if (unknownOutcome.isRefusal) "refused" else "unknown")
                .put("database", unknownOutcome.databaseName)
                .put("resource", unknownOutcome.resourceName)
                .put("revision", unknownOutcome.revision)
                .put("commitTimestamp", unknownOutcome.commitTimestamp.toString())
        )
        return@Handler
    }
    // REST-231: another request committed to what this one wanted to change, and the query could not be
    // evaluated again.
    val conflict = revisionConflictIn(failure)
    if (conflict != null) {
        endWithErrorResponse(
            failureRoutingContext.response(),
            HttpResponseStatus.CONFLICT.code(),
            conflict.message + savedNote(failureRoutingContext),
            savedMembers(failureRoutingContext)
                .put("code", "${conflict.code.prefix}:${conflict.code.localName}")
                .put("database", conflict.databaseName())
                .put("resource", conflict.resourceName())
                .put("revision", conflict.revision())
                .put("newestRevision", conflict.newestRevision())
        )
        return@Handler
    }
    // REST-211: a refused conditional write, 412 or 428, never reported as 400.
    val preconditionFailure =
        generateSequence(failure) { it.cause }.filterIsInstance<PreconditionFailureException>().firstOrNull()
    // JAPI-304: the content of the request would be a second root element. Other illegal states are
    // faults of the server and stay a 500.
    val secondRootElement =
        generateSequence(failure) { it.cause }.filterIsInstance<SecondRootElementException>().firstOrNull()
    // REST-209: a document that is not well-formed, or that JAPI-320 refuses, is the client's fault.
    val refusedXml = refusedXml(failure)
    // TXN-921: the request holds a value that cannot be stored exactly; the message names it.
    val unstorableValue =
        generateSequence(failure) { it.cause }.filterIsInstance<UnstorableValueException>().firstOrNull()
    // REST-209: the revision exists and its content is gone for good, whichever read selected it. The
    // history loads its revisions on other threads, whose failure arrives wrapped.
    val pruned = generateSequence(failure) { it.cause }.filterIsInstance<SirixRevisionPrunedException>().firstOrNull()
    // REST-209, FMT-248: the stored data is at fault, not the request, even inside a query error.
    val unreadablePage = SirixCorruptionException.causeOf(failure)
    val resolvedStatus = when {
        statusCode > 0 && statusCode != HttpResponseStatus.INTERNAL_SERVER_ERROR.code() -> statusCode
        preconditionFailure != null -> preconditionFailure.statusCode
        httpFailure != null -> httpFailure.statusCode
        unreadablePage != null -> HttpResponseStatus.INTERNAL_SERVER_ERROR.code()
        secondRootElement != null || refusedXml != null -> HttpResponseStatus.BAD_REQUEST.code()
        // A query evaluation/type error (err:XPTY..., err:XQDY..., FO...) is a CLIENT
        // error: the query came from the request. Masking it as a generic 500 hid the
        // actionable message (e.g. "array() expected" for an object-rooted resource).
        failure is QueryException -> HttpResponseStatus.BAD_REQUEST.code()
        // The HandlerPreconditions contract: malformed parameters/preconditions throw
        // IllegalArgumentException — a client error. Only the message branch below
        // existed, so these still surfaced with a 500 status.
        failure is IllegalArgumentException -> HttpResponseStatus.BAD_REQUEST.code()
        unstorableValue != null -> HttpResponseStatus.BAD_REQUEST.code()
        pruned != null -> HttpResponseStatus.GONE.code()
        statusCode > 0 -> statusCode
        else -> HttpResponseStatus.INTERNAL_SERVER_ERROR.code()
    }

    // Return a safe error message without internal details
    val safeMessage = when {
        preconditionFailure != null -> preconditionFailure.message ?: "Precondition failed"
        httpFailure != null -> httpFailure.payload ?: HttpResponseStatus.valueOf(resolvedStatus).reasonPhrase()
        unreadablePage != null -> unreadablePage.message ?: "Unreadable page"
        secondRootElement != null -> secondRootElement.message ?: "Bad request"
        failure is QueryException -> failure.message ?: "Query error"
        refusedXml != null -> refusedXml.message ?: "Bad request"
        failure is IllegalArgumentException -> failure.message ?: "Bad request"
        unstorableValue != null -> unstorableValue.message ?: "Bad request"
        pruned != null -> pruned.message
        resolvedStatus == 404 -> "Not found"
        resolvedStatus == 401 -> "Unauthorized"
        resolvedStatus == 403 -> "Forbidden"
        resolvedStatus in 400..499 -> failure?.message ?: "Bad request"
        else -> "Internal server error"
    }

    // REST-211: a refused conditional write names the head to re-read, when one resource has one.
    val currentEntityTag = preconditionFailure?.currentEntityTag
    val response = failureRoutingContext.response()
    if (currentEntityTag != null && !response.ended() && !response.headWritten()) {
        response.putHeader(HttpHeaders.ETAG, currentEntityTag)
    }

    endWithErrorResponse(
        response, resolvedStatus, safeMessage + savedNote(failureRoutingContext), savedMembers(failureRoutingContext)
    )
}

/** Marks a request that has saved something although it fails (REST-232). */
internal fun RoutingContext.markSaved() {
    put(SAVED, true)
}

private const val SAVED = "sirix.query.saved"

private fun savedNote(context: RoutingContext): String =
    if (context.get<Boolean>(SAVED) == true) " $SAVED_WITHOUT_ANSWER_MESSAGE" else ""

private fun savedMembers(context: RoutingContext): JsonObject =
    JsonObject().apply { if (context.get<Boolean>(SAVED) == true) put("commitOutcome", "committed") }

/** What a client is told whose request has committed something and then could not be answered (REST-232). */
internal const val SAVED_WITHOUT_ANSWER_MESSAGE =
    "What the request had committed before is saved; only the answer is incomplete. Do not send the request " +
        "again as it is: it would repeat those changes."

/**
 * What a client is told when a commit's durability is unknown (TXN-705): not that the request
 * failed, and not to send it again without looking. The server opens the database per request, so the
 * history of the resource shows which outcome occurred as soon as no overlapping request holds the
 * database open. Until then the history itself says that it cannot tell.
 */
internal const val COMMIT_OUTCOME_UNKNOWN_MESSAGE =
    "The outcome of the commit is unknown: the revision may or may not exist. Do not repeat the request " +
        "before reading the history of the resource: once the history has no commitOutcome member, the " +
        "commit happened only if it lists this revision with this commit timestamp."

/**
 * What a client is told whose write was refused because the commit of an earlier request has an unknown
 * outcome (TXN-705): the revision in the answer is not one of its own.
 */
internal const val COMMIT_OUTCOME_REFUSED_MESSAGE =
    "The write was refused and changed nothing in this resource, because the outcome of an earlier commit " +
        "of this resource is unknown. The revision and the commit timestamp are those of that earlier " +
        "commit. The write may be sent again once the history of the resource has no commitOutcome member."

/**
 * Answers a request whose path or query string is not valid percent-encoding (REST-209). Vert.x decodes
 * both while it selects a route, before any route's failure handler applies, and would end the response
 * with a plain-text "Bad Request".
 */
internal fun undecodableRequestHandler(): Handler<RoutingContext> = Handler { ctx ->
    endWithErrorResponse(
        ctx.response(),
        HttpResponseStatus.BAD_REQUEST.code(),
        "The request path or query string is not valid percent-encoding"
    )
}

/**
 * What the XML parser has against a document of the request, wherever it sits in the cause chain, or
 * null. The parser reports a failed read of the server in the same type and nests that failure; bytes
 * that are no characters in the encoding of the document are the document's fault.
 */
private fun refusedXml(failure: Throwable?): XMLStreamException? =
    generateSequence(failure) { it.cause }.filterIsInstance<XMLStreamException>().firstOrNull()
        ?.takeIf {
            val cause = it.nestedException
            cause !is IOException || cause is CharConversionException || cause is CharacterCodingException
        }

internal fun endWithErrorResponse(
    response: HttpServerResponse,
    statusCode: Int,
    message: String?,
    details: JsonObject? = null
) {
    if (response.ended() || response.headWritten()) {
        return
    }
    response.setStatusCode(statusCode)
        .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
    val body = JsonObject()
        .put("statusCode", statusCode)
        .put("message", message ?: "An error occurred")
    if (details != null) {
        body.mergeIn(details)
    }
    response.end(body.encode())
}
