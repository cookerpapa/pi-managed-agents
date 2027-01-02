package dev.pma.android

import java.math.BigDecimal
import java.math.MathContext

/** Desk calculator. Each operator settles the previous one, from left to right. */
class Calculator {
    companion object {
        val keys = listOf("C", "back", "/", "*", "7", "8", "9", "-", "4", "5", "6", "+", "1", "2", "3", "=", "0", ".")
    }

    private var entry = "0"
    private var left = BigDecimal.ZERO
    private var operator = ""
    private var finished = false

    val display: String get() = entry.ifEmpty { "${left.toPlainString()} $operator" }

    private fun reset(value: String = "0") {
        entry = value
        left = BigDecimal.ZERO
        operator = ""
        finished = true
    }

    fun press(key: String) {
        require(key in keys)
        if (entry == "Error") reset()
        when (key) {
            "C" -> reset()
            "back" -> {
                if (entry.isEmpty()) reset(left.toPlainString())
                else entry = entry.dropLast(1).takeUnless { it.isEmpty() || it == "-" } ?: "0"
                finished = false
            }
            "+", "-", "*", "/", "=" -> {
                if (entry.isNotEmpty()) {
                    val right = entry.toBigDecimal()
                    left = when (operator) {
                        "+" -> left + right
                        "-" -> left - right
                        "*" -> left * right
                        "/" -> if (right.signum() == 0) return reset("Error")
                            else left.divide(right, MathContext.DECIMAL64)
                        else -> right
                    }.stripTrailingZeros()
                    if (left.toPlainString().length > 24) return reset("Error")
                }
                if (key == "=") return reset(left.toPlainString())
                operator = key
                entry = ""
                finished = false
            }
            else -> {
                if (finished || entry.isEmpty()) entry = "0"
                finished = false
                if (key == "." && '.' in entry) return
                if (entry == "0" && key != ".") entry = ""
                if (entry.length >= 24) return reset("Error")
                entry += key
            }
        }
    }
}
