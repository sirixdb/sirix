package io.sirix.pit.fixture

import java.io.StringReader

/**
 * One source construct per member, compiled by the Kotlin release the build pins. The filter test
 * mutates this class with PIT's real engine and names each member's expected outcome.
 */
class KotlinShapes {

    /** K1: a platform-typed expression stored in a non-null variable. */
    fun platformExpression(): Int {
        val version: String = System.getProperty("java.version")
        return version.length
    }

    /** K1: the parameter check of a public function. */
    fun nonNullParameter(text: String): Int = text.length

    /** K1, written in the source: the `!!` operator compiles to the same intrinsic. */
    fun notNullAssertion(text: String?): Int = text!!.length

    /** K1: a cast from a nullable type. */
    fun nullableCast(value: Any?): Number = value as Number

    /** Control: an explicit null check is the program's own decision and stays. */
    fun explicitNullCheck(text: String?): Int {
        if (text == null) {
            throw IllegalArgumentException("text")
        }
        return text.length
    }

    /** Control: the inlined close call of `use` stays. */
    fun closesItsReader(): Int = StringReader("x").use { it.read() }

    /** K4: a lambda whose result is Unit. */
    fun unitLambda(sink: MutableList<String>): () -> Unit = { sink.add("x") }

    /** Control: a lambda that returns an object keeps its return mutant. */
    fun objectLambda(): () -> StringBuilder = { StringBuilder("x") }

    /** K2 once (entry) and K3 twice (two suspension points); the two resumptions' checks stay. */
    suspend fun awaitsTwice(source: suspend () -> Int): Int {
        val first = source()
        val second = source()
        return first + second
    }
}
