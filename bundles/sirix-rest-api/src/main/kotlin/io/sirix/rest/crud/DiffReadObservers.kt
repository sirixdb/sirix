package io.sirix.rest.crud

import io.sirix.service.json.serialize.DiffReadWork
import io.vertx.ext.web.RoutingContext
import java.util.concurrent.ConcurrentHashMap

/**
 * Optional request-local work probes. No probe is selected from an HTTP
 * header unless a process-local observer has explicitly been registered.
 * Only an explicitly registered plain-read control borrows an observed cursor;
 * ordinary requests execute the unobserved serializer.
 */
internal object DiffReadObservers {
    private val observers = ConcurrentHashMap<String, DiffReadWork.Observer>()

    fun register(id: String, observer: DiffReadWork.Observer): AutoCloseable {
        check(observers.putIfAbsent(id, observer) == null) { "Observation already registered" }
        return AutoCloseable { observers.remove(id, observer) }
    }

    fun lookup(ctx: RoutingContext): DiffReadWork.Observer? =
        if (observers.isEmpty()) null else ctx.request().getHeader("X-Test-Observation")?.let(observers::get)
}
