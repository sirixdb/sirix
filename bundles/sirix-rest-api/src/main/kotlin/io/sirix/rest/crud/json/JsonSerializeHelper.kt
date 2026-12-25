package io.sirix.rest.crud.json

import io.sirix.rest.crud.putReadHeaders
import io.vertx.core.buffer.Buffer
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
        putReadHeaders(ctx, "application/json", manager, revisions)
        return Buffer.buffer(out.toByteArray())
    }
}
