package io.sirix.rest.crud.json

import io.sirix.rest.crud.ConditionalToken
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.RoutingContext
import io.sirix.api.json.JsonResourceSession
import java.io.ByteArrayOutputStream
import java.util.concurrent.Callable

class JsonSerializeHelper {
    /**
     * Byte pipeline: the serializer wrote UTF-8 directly to [out], so the bytes are wrapped
     * wire-ready — no intermediate String and no re-encoding on [io.vertx.core.http.HttpServerResponse.end].
     */
    fun serialize(
        serializer: Callable<*>,
        out: ByteArrayOutputStream,
        ctx: RoutingContext,
        manager: JsonResourceSession,
        revisions: IntArray,
    ): Buffer {
        serializer.call()
        writeResponseHeaders(ctx, manager, revisions)
        return Buffer.buffer(out.toByteArray())
    }

    /**
     * REST-205: a response serializing exactly one revision carries that revision's token, whatever
     * the resource's hash configuration; one serializing several carries none, because no single
     * revision identifies it. The node, if one is addressed, was resolved before serialization.
     */
    private fun writeResponseHeaders(ctx: RoutingContext, manager: JsonResourceSession, revisions: IntArray) {
        val response = ctx.response().setStatusCode(200).putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
        if (revisions.size == 1) {
            response.putHeader(HttpHeaders.ETAG, ConditionalToken.entityTag(manager.resourceConfig, revisions[0]))
        }
    }
}
