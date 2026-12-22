package io.sirix.rest.crud

import io.sirix.query.json.JsonDBStore
import io.sirix.query.node.XmlDBStore
import io.sirix.rest.crud.json.JsonSessionDBStore
import io.sirix.rest.crud.xml.XmlSessionDBStore
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource

/**
 * A session store answers for the store it wraps. Kotlin's `by` delegation skips Java default
 * methods, so a default method that is not overridden silently answers its default instead of the
 * wrapped store's value. Every one must therefore be written out.
 */
@Tag("offline")
class SessionStoreDelegationTest {

    @ParameterizedTest
    @MethodSource("sessionStores")
    fun everyDefaultMethodIsOverridden(store: Class<*>, sessionStore: Class<*>) {
        val answeredByDefault = store.methods.filter { it.isDefault }
            .filter { sessionStore.getMethod(it.name, *it.parameterTypes).isDefault }
            .map { it.toGenericString() }
        assertEquals(emptyList<String>(), answeredByDefault)
    }

    companion object {
        @JvmStatic
        fun sessionStores(): List<Arguments> = listOf(
            Arguments.of(JsonDBStore::class.java, JsonSessionDBStore::class.java),
            Arguments.of(XmlDBStore::class.java, XmlSessionDBStore::class.java)
        )
    }
}
