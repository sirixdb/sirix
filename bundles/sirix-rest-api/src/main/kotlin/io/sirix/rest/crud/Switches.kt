package io.sirix.rest.crud

import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext

/*
 * REST-230: the one reader of the parameters that switch something on or off. A handler checks the
 * switches its route declares before it touches the storage and reads their values where it needs them.
 */

/** The switches of a query request, on every route that takes a query. */
private val QUERY_SWITCHES = arrayOf("nodeIdentity", "plan")

/**
 * The value of the switch [name], or null when the request does not carry it: `true` or an empty
 * value is on, `false` is off. Of a repeated parameter the first value counts.
 *
 * @throws IllegalArgumentException (400) naming the switch for any other value
 */
internal fun requestedSwitch(ctx: RoutingContext, name: String): Boolean? =
    when (val value = ctx.queryParam(name).firstOrNull()) {
        null -> null
        "", "true" -> true
        "false" -> false
        else -> throw IllegalArgumentException(
            "$name must be true, false or empty (which means true), but was '$value'"
        )
    }

/**
 * The value of a switch that a query request may also carry as the member [name] of its JSON body,
 * where it is a JSON boolean. The query parameter wins; without either the switch is off.
 *
 * @throws IllegalArgumentException (400) naming the switch for any other value
 */
internal fun querySwitch(ctx: RoutingContext, jsonBody: JsonObject?, name: String): Boolean =
    requestedSwitch(ctx, name) ?: when (val value = jsonBody?.getValue(name)) {
        null -> false
        is Boolean -> value
        else -> throw IllegalArgumentException("$name must be a JSON boolean but was ${jsonTypeOf(value)}")
    }

/** Refuses a value that is none of its switch's for each of [names], whether or not the request uses it. */
internal fun requireSwitches(ctx: RoutingContext, vararg names: String) {
    for (name in names) requestedSwitch(ctx, name)
}

/** [requireSwitches] for a route that takes a query: its own switches [names] and those of the query. */
internal fun requireQuerySwitches(ctx: RoutingContext, jsonBody: JsonObject?, vararg names: String) {
    requireSwitches(ctx, *names)
    for (name in QUERY_SWITCHES) querySwitch(ctx, jsonBody, name)
}

/** Whether the answer is indented. Without `prettyPrint` nothing is added to the stored content. */
internal fun prettyPrints(ctx: RoutingContext): Boolean = requestedSwitch(ctx, "prettyPrint") ?: false
