package io.sirix.rest.crud

import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.constraints.IntRange
import net.jqwik.api.constraints.Size
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.mockito.Mockito

/**
 * REST-204 / REST-205: the grammar of the conditional-write token, over random incarnation ids and
 * revisions.
 *
 * The expected text comes from `String.format` and a regular expression written from the
 * requirement, so it shares no code with the server's formatter or parser. The token is built from
 * the incarnation id and the revision alone: no property here has a resource, so none can depend
 * on a node hash.
 */
@Tag("offline")
class ConditionalTokenProperty {

    /** One member of an `If-Match` list as a client may write it. */
    data class Member(val incarnationId: Long, val revision: Int, val quoted: Boolean, val separator: String)

    @Property(tries = 500)
    fun theEmittedEntityTagIsTheSpecifiedGrammarAndReadsBackAsTheSameToken(
        @ForAll incarnationId: Long, @ForAll @IntRange(min = 0) revision: Int
    ) {
        val entityTag = ConditionalToken.entityTag(incarnationId, revision)

        assertEquals("\"%016x.%d\"".format(incarnationId, revision), entityTag)
        assertTrue(GRAMMAR.matches(entityTag), entityTag)

        for (sent in listOf(entityTag, entityTag.removeSurrounding("\""))) {
            for (name in listOf(HttpHeaders.IF_MATCH, HttpHeaders.ETAG)) {
                val header = checkNotNull(IfMatchHeader.of(request(name, sent)))
                assertTrue(header.next(), sent)
                assertEquals(IfMatchHeader.Kind.TOKEN, header.kind)
                assertEquals(incarnationId, header.incarnationId, sent)
                assertEquals(revision, header.revision, sent)
                assertFalse(header.next(), sent)
            }
        }
    }

    @Property(tries = 300)
    fun aListYieldsItsMembersInOrderAndAgainAfterRewind(@ForAll("members") @Size(min = 1, max = 6) members: List<Member>) {
        val value = StringBuilder()
        for (member in members) {
            val token = "%016x.%d".format(member.incarnationId, member.revision)
            value.append(if (member.quoted) "\"$token\"" else token).append(member.separator)
        }
        val header = checkNotNull(IfMatchHeader.of(request(HttpHeaders.IF_MATCH, value.toString())))

        repeat(2) {
            for (member in members) {
                assertTrue(header.next(), value.toString())
                assertEquals(IfMatchHeader.Kind.TOKEN, header.kind)
                assertEquals(member.incarnationId, header.incarnationId, value.toString())
                assertEquals(member.revision, header.revision, value.toString())
            }
            assertFalse(header.next(), value.toString())
            header.rewind()
        }
    }

    @Property(tries = 300)
    fun aMalformedMemberIsRefusedEvenBesideAWellFormedOne(
        @ForAll incarnationId: Long,
        @ForAll @IntRange(min = 0) revision: Int,
        @ForAll("damages") damage: Int,
        @ForAll @IntRange(min = 0, max = 15) digit: Int,
        @ForAll listed: Boolean
    ) {
        val hex = "%016x".format(incarnationId)
        val malformed = when (damage) {
            0 -> "$hex$revision"                                           // no separator: the retired hash form
            1 -> "${hex.substring(1)}.$revision"                           // 15 digits
            2 -> "${hex}0.$revision"                                       // 17 digits
            3 -> "${hex.replaceRange(digit, digit + 1, "g")}.$revision"    // not a hexadecimal digit
            4 -> "${hex.replaceRange(digit, digit + 1, "A")}.$revision"    // upper case
            5 -> "$hex."                                                   // no revision
            6 -> "$hex.-$revision"                                         // a sign
            7 -> "$hex.${revision}x"                                       // trailing content
            8 -> "\"$hex.$revision"                                        // no closing quote
            else -> "\"$hex.$revision\"x"                                  // content after the closing quote
        }
        val value = if (listed) "\"%016x.%d\", $malformed".format(incarnationId, revision) else malformed

        assertThrows(IllegalArgumentException::class.java) { IfMatchHeader.of(request(HttpHeaders.IF_MATCH, value)) }
    }

    @Provide
    fun members(): Arbitrary<List<Member>> {
        val separators = Arbitraries.of(",", ", ", " ,\t", ",,", " , , ")
        val member = Arbitraries.longs().flatMap { id ->
            Arbitraries.integers().greaterOrEqual(0).flatMap { revision ->
                Arbitraries.of(true, false).flatMap { quoted ->
                    separators.map { separator -> Member(id, revision, quoted, separator) }
                }
            }
        }
        return member.list()
    }

    @Provide
    fun damages(): Arbitrary<Int> = Arbitraries.integers().between(0, 9)

    private fun request(name: CharSequence, value: String): HttpServerRequest {
        val request = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(request.getHeader(name)).thenReturn(value)
        return request
    }

    private companion object {
        /** REST-204: 16 lowercase hexadecimal digits, a dot, a non-negative decimal revision, quoted. */
        val GRAMMAR = Regex("^\"[0-9a-f]{16}\\.(0|[1-9][0-9]*)\"$")
    }
}
