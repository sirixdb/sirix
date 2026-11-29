package io.sirix.rest.crud

import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException

/**
 * The preconditions of PUT `/{database}/{resource}` (REST-217): `If-None-Match: *` makes the
 * request create-only and `If-Match: *` makes it replace-only, each answered 412 without effect
 * when it fails. RFC 9110 §13.2.2 evaluates `If-None-Match` first, so a request carrying both is
 * refused on the existing resource whatever `If-Match` says.
 *
 * Token-valued `If-Match` belongs to the conditional-write token of REST-204, which this
 * deployment does not issue yet (it depends on the FMT-209 incarnation id). A supplied token would
 * therefore be compared against nothing, so it is refused as a client error rather than silently
 * ignored: a client must not believe it holds a protection the server cannot give.
 *
 * The legacy request `ETag` header, which REST-204 keeps as an alias of `If-Match` on update and
 * delete, is not read here: this route never evaluated a precondition before, so no caller ever got
 * one from that header, and refusing the node hashes clients send on PUT today would break requests
 * that are correct under the current contract. This route reads only `If-Match` and `If-None-Match`
 * as precondition headers.
 */
data class CreatePreconditions(val requireAbsent: Boolean, val requirePresent: Boolean) {

    companion object {
        /** No precondition: the plain create-or-replace request. */
        val NONE = CreatePreconditions(requireAbsent = false, requirePresent = false)

        private const val ANY = "*"

        /**
         * Read the preconditions of a create-or-replace request, rejecting a value this route
         * cannot evaluate with 400 before anything is touched.
         */
        fun of(ctx: RoutingContext): CreatePreconditions {
            val ifNoneMatch = ctx.request().getHeader("If-None-Match")?.trim()
            val ifMatch = ctx.request().getHeader("If-Match")?.trim()

            if (ifNoneMatch != null && ifNoneMatch != ANY) {
                throw IllegalArgumentException(
                    "If-None-Match on resource creation accepts only '*' (create-only): '$ifNoneMatch'"
                )
            }
            if (ifMatch != null && ifMatch != ANY) {
                throw IllegalArgumentException(
                    "If-Match on resource creation accepts only '*' until conditional-write tokens are issued: " +
                        "'$ifMatch'"
                )
            }
            return CreatePreconditions(requireAbsent = ifNoneMatch != null, requirePresent = ifMatch != null)
        }
    }

    /**
     * Refuse the request when its precondition does not hold for what the name currently holds.
     *
     * @param resourceName the resource the request addresses
     * @param exists whether that resource exists, read inside its mutation hold
     * @throws HttpException 412, leaving the database and the resource unchanged
     */
    fun check(resourceName: String, exists: Boolean) {
        if (requireAbsent && exists) {
            throw HttpException(412, "Resource '$resourceName' already exists (If-None-Match: *)")
        }
        if (requirePresent && !exists) {
            throw HttpException(412, "Resource '$resourceName' does not exist (If-Match: *)")
        }
    }
}
