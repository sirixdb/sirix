package io.sirix.rest.crud

import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException

/**
 * The preconditions of PUT `/{database}/{resource}` (REST-217): `If-None-Match: *` makes the
 * request create-only, and `If-Match` is the conditional-write token of REST-204, in the same
 * grammar and with the same list, quoting, weak-tag and `*` rules. RFC 9110 §13.2.2 evaluates
 * `If-None-Match` first, so a request carrying both is refused on the existing resource whatever
 * `If-Match` says.
 *
 * Existence decides what the name currently holds can decide on its own: `If-None-Match: *` on an
 * existing resource and any `If-Match` on an absent one are 412 without a token, because neither
 * names a surviving head. Everything else is decided by the single conditional check of the write
 * transaction (JAPI-111, TXN-311) on the resource the replacement would destroy; nothing here
 * compares records.
 *
 * The legacy request `ETag` header, which REST-204 keeps as an alias of `If-Match` on update and
 * delete, is not read here: this route never evaluated a precondition from it, so refusing the node
 * hashes clients send on PUT today would break requests that are correct under the published
 * contract. This route reads only `If-Match` and `If-None-Match` as precondition headers.
 */
class CreatePreconditions private constructor(
    private val requireAbsent: Boolean,
    private val ifMatch: IfMatchHeader?
) {

    companion object {
        /** No precondition: the plain create-or-replace request. */
        val NONE = CreatePreconditions(requireAbsent = false, ifMatch = null)

        private const val ANY = "*"

        /**
         * Read the preconditions of a create-or-replace request, rejecting a value this route
         * cannot evaluate with 400 before anything is touched.
         */
        fun of(ctx: RoutingContext): CreatePreconditions {
            val ifNoneMatch = ctx.request().getHeader("If-None-Match")?.trim()

            require(ifNoneMatch == null || ifNoneMatch == ANY) {
                "If-None-Match on resource creation accepts only '*' (create-only): '$ifNoneMatch'"
            }
            return CreatePreconditions(ifNoneMatch != null, IfMatchHeader.ofIfMatch(ctx.request()))
        }
    }

    /**
     * Refuse the request when what the name currently holds already decides it, before the
     * resource is opened.
     *
     * @param resourceName the resource the request addresses
     * @param exists whether that resource exists, read inside its mutation hold
     * @throws HttpException 412, leaving the database and the resource unchanged
     */
    fun check(resourceName: String, exists: Boolean) {
        if (requireAbsent && exists) {
            throw HttpException(412, "Resource '$resourceName' already exists (If-None-Match: *)")
        }
        if (ifMatch != null && !exists) {
            throw HttpException(412, "Resource '$resourceName' does not exist (If-Match)")
        }
    }

    /**
     * Evaluate the token against the head of the resource the replacement would destroy, as the
     * resource-level check of TXN-311 on that resource's own writer (REST-217). Called inside the
     * replacement's hold, after authorization and before anything is read from the body, written or
     * removed; a refusal therefore destroys nothing.
     *
     * A resource that persists `requirePreconditions` is decided here too, so a replacement that
     * carries no token is refused with 428 rather than discarding the history the setting protects
     * (CONF-109).
     *
     * Only a token has to be decided on the resource itself. `If-Match: *` asks whether the target
     * exists, which [check] already established, and the 428 needs the current head rather than a
     * writer, so neither admits one: admitting a writer would wait for another writer of the
     * resource and then answer 500, and would refuse a resource the unconditional replacement below
     * replaces fine.
     *
     * @param database the open database holding [resourceName]
     * @param resourceName the existing resource the request would replace
     * @param strict whether that resource persists `requirePreconditions`
     * @return the state the token was decided against, which the publish requires again, or `null`
     * when no token was decided and the replacement keeps the behaviour of TXN-405
     * @throws PreconditionFailureException 412 if the token does not hold, 428 if [strict] and the
     * request carries none
     */
    internal fun checkAgainstTheReplacedResource(
        database: Database<*>,
        resourceName: String,
        strict: Boolean
    ): ReplacedResourceState? {
        if (ifMatch != null && ifMatch.acceptsAnyExistingTarget()) {
            return null
        }
        if (ifMatch == null && !strict) {
            return null
        }
        // One session decides both refusals, and it is the only thing either of them opens.
        database.beginResourceSession(resourceName).use { session ->
            if (ifMatch == null) {
                throw missingPreconditionFailure(session.resourceConfig, session.mostRecentRevisionNumber)
            }
            // The writer carries the engine's check (JAPI-111); closing the session rolls it back
            // and frees the write permit, so it needs no close of its own.
            val writer = session.beginNodeTrx()
            checkWritePrecondition(ifMatch, writer, writer as NodeCursor, WriteTarget.RESOURCE)
            return ReplacedResourceState(
                writer.resourceSession.resourceConfig.incarnationId,
                writer.revisionNumber - 1
            )
        }
    }
}
