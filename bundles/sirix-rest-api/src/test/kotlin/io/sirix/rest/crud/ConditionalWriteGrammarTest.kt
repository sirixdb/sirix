package io.sirix.rest.crud

import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpServerRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito

/**
 * REST-204 / REST-205: the grammar of the conditional-write token at its edges. The token is
 * `<incarnation-hex>.<revision>`: exactly 16 lowercase hexadecimal digits, a dot, a non-negative
 * decimal integer; quoted or bare, in a comma-separated list, beside `*` and weak tags.
 *
 * [ConditionalTokenProperty] states the same grammar over random values; the cases here are the
 * fixed edges: the first and last digit of each range, the characters next to them, revision 0 and
 * the largest revision.
 */
@Tag("offline")
class ConditionalWriteGrammarTest {

    @Test
    fun theEntityTagIsSixteenLowercaseHexDigitsADotAndTheDecimalRevisionInQuotes() {
        assertEquals("\"0000000000000000.0\"", ConditionalToken.entityTag(0L, 0))
        assertEquals("\"0123456789abcdef.10\"", ConditionalToken.entityTag(0x0123456789abcdefL, 10))
        assertEquals("\"ffffffffffffffff.2147483647\"", ConditionalToken.entityTag(-1L, Int.MAX_VALUE))
        assertEquals("\"8000000000000000.9\"", ConditionalToken.entityTag(Long.MIN_VALUE, 9))
        assertEquals("\"0000000000000001.1000000000\"", ConditionalToken.entityTag(1L, 1_000_000_000))
        assertEquals("\"0000000000000001.999999999\"", ConditionalToken.entityTag(1L, 999_999_999))
    }

    @Test
    fun aNegativeRevisionHasNoEntityTag() {
        assertThrows(IllegalArgumentException::class.java) { ConditionalToken.entityTag(1L, -1) }
    }

    @Test
    fun everyHexadecimalAndDecimalDigitIsRead() {
        val header = header("0123456789abcdef.1234567890, \"fedcba9876543210.0\"")
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.TOKEN, header.kind)
        assertEquals(0x0123456789abcdefL, header.incarnationId)
        assertEquals(1_234_567_890, header.revision)
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.TOKEN, header.kind)
        assertEquals(-0x123456789abcdf0L, header.incarnationId)
        assertEquals(0, header.revision)
        assertFalse(header.next())
    }

    @Test
    fun aRevisionBeyondTheLargestOneIsWellFormedAndSaturates() {
        val header = header("\"0000000000000001.2147483648\", 0000000000000001.99999999999999999999")
        assertTrue(header.next())
        assertEquals(Int.MAX_VALUE, header.revision)
        assertTrue(header.next())
        assertEquals(Int.MAX_VALUE, header.revision)
        assertFalse(header.next())
    }

    @Test
    fun starWeakTagsAndEmptyListElementsAreRead() {
        val header = header(" , *,W/\"0000000000000001.1\" ,\t\"0000000000000002.2\",, ")
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.ANY, header.kind)
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.WEAK, header.kind)
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.TOKEN, header.kind)
        assertEquals(2L, header.incarnationId)
        assertEquals(2, header.revision)
        assertFalse(header.next())

        header.rewind()
        assertTrue(header.next())
        assertEquals(IfMatchHeader.Kind.ANY, header.kind)
    }

    @Test
    fun theLegacyRequestETagHeaderIsReadWhenIfMatchIsAbsentAndNoHeaderIsNoPrecondition() {
        val legacy = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(legacy.getHeader(HttpHeaders.ETAG)).thenReturn("\"0000000000000007.3\"")
        val header = checkNotNull(IfMatchHeader.of(legacy))
        assertTrue(header.next())
        assertEquals(7L, header.incarnationId)
        assertEquals(3, header.revision)

        assertNull(IfMatchHeader.of(Mockito.mock(HttpServerRequest::class.java)))
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            // The characters directly below and above each digit range, and upper case.
            "/000000000000000.1", ":000000000000000.1", "`000000000000000.1", "g000000000000000.1",
            "A000000000000000.1", "F000000000000000.1", "000000000000000/.1", "000000000000000g.1",
            "0000000000000001./", "0000000000000001.:", "0000000000000001.1/", "0000000000000001.:1",
            // Length, separator, sign and missing parts.
            "000000000000001.1", "00000000000000001.1", "0000000000000001", "00000000000000011",
            "-8243578621958", "0000000000000001.", ".1", "0000000000000001.-1", "0000000000000001.+1",
            "0000000000000001.1.2", "0000000000000001.1x",
            // Quoting and list structure.
            "\"0000000000000001.1", "\"0000000000000001.1\"x", "\"0000000000000001.1\" \"0000000000000001.2\"",
            "W/\"0000000000000001.1", "*x", "", " ", ",", " , ,",
            // A well-formed member does not excuse a malformed one.
            "\"0000000000000001.1\", 0000000000000001", "0000000000000001, \"0000000000000001.1\"",
            "*, 0000000000000001.x"
        ]
    )
    fun aMalformedHeaderIsRefused(value: String) {
        assertThrows(IllegalArgumentException::class.java) { header(value) }
    }

    private fun header(value: String): IfMatchHeader {
        val request = Mockito.mock(HttpServerRequest::class.java)
        Mockito.`when`(request.getHeader(HttpHeaders.IF_MATCH)).thenReturn(value)
        return checkNotNull(IfMatchHeader.of(request))
    }
}
