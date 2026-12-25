package io.sirix.rest.crud

import io.sirix.access.ResourceAccessScope
import io.sirix.index.aggregate.DerivedIndexMaintainer
import io.vertx.core.http.HttpServerRequest
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import java.nio.file.Path

/**
 * The scope of the policy a `DELETE /{database}/{resource}` binds around the removal
 * ([ResourceAccessScope.Policy.checksRemoval]), which the engine asks before it removes a resource:
 * *is this removal the one the request decides?*
 *
 * REST-212 and CONF-109 answer it for exactly one resource. A token names the resource the request
 * path addresses; the hidden derived-index resource the engine maintains beside it carries none of
 * its own, and no other resource of the database is addressed at all. A yes makes the engine open a
 * session and admit a writer the policy then judges, so a yes about the companion would open one
 * after the addressed resource's directory is already gone, for a removal no token is about.
 *
 * The removal of the companion is a cascade of the addressed removal: it still happens, and this
 * policy leaves it to the engine.
 */
@Tag("offline")
class ResourceDeletePolicyTest {

    private val database: Path = Path.of("sirix-data", "db")

    @Test
    @DisplayName("REST-212: the removal of the addressed resource is the one the request decides")
    fun theAddressedRemovalIsTheOneTheRequestDecides() {
        assertTrue(
            policyOn("doc").checksRemoval(database, "doc"),
            "the resource the path names is the one the token is about"
        )
    }

    @Test
    @DisplayName("CONF-109: the derived companion is removed without a writer this request judges")
    fun theDerivedCompanionIsLeftToTheEngine() {
        assertFalse(
            policyOn("doc").checksRemoval(database, "doc" + DerivedIndexMaintainer.SUFFIX),
            "the derived index of the addressed resource carries no token of its own"
        )
    }

    @Test
    @DisplayName("REST-212: no other resource of the database is the addressed one")
    fun anotherResourceIsNotTheAddressedOne() {
        val policy = policyOn("doc")
        assertFalse(policy.checksRemoval(database, "other"), "an unrelated resource is not addressed")
        assertFalse(policy.checksRemoval(database, "doc2"), "a name the addressed one is a prefix of is not it")
        assertFalse(policy.checksRemoval(database, "do"), "a name that is a prefix of the addressed one is not it")
    }

    /** The request is never read to decide the question, so an unstubbed one answers it. */
    private fun policyOn(resource: String): ResourceAccessScope.Policy =
        ResourceDeletePolicy(Mockito.mock(HttpServerRequest::class.java), resource)
}
