package dev.pma.android

import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class CalculatorTest {
    private val calculator = Calculator()

    private fun type(keys: String): String {
        keys.forEach { calculator.press(it.toString()) }
        return calculator.display
    }

    @Test fun decimalEntryAndSequentialOperations() {
        assertEquals("0", calculator.display)
        assertEquals("0.3", type("0.1+.2="))
        assertEquals("6", type("*20="))
        assertEquals("-4", type("2-5*2+2="))
        assertEquals("0.3333333333333333", type("1/3="))
        assertEquals("0", type("C"))
    }

    @Test fun editOperandOrReplacePendingOperator() {
        assertEquals("12 +", type("0012+"))
        assertEquals("12 -", type("-"))
        calculator.press("back")
        assertEquals("12", calculator.display)
        assertEquals("3.45", type("+3..45"))
        calculator.press("back")
        assertEquals("15.4", type("="))
        assertEquals("7", type("7"))
        calculator.press("back")
        assertEquals("0", calculator.display)
    }

    @Test fun errorsClearWithoutPreservingPendingOperations() {
        assertEquals("Error", type("5/0.0="))
        assertEquals("8", type("4+4="))
        assertEquals("Error", type("9".repeat(25)))
        assertEquals("0", type("C"))
        assertThrows(IllegalArgumentException::class.java) { calculator.press("1+2") }
        assertEquals("0", calculator.display)
    }
}
