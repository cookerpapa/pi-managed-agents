package dev.pma.android

import dev.pma.link.DeviceCall
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class PhoneToolsTest {
    private var foreground = true
    private var connected = true
    private var dispatch: (Runnable) -> Unit = { it.run() }
    private val calculator = Calculator()
    private val observed = mutableListOf<String>()
    private val tools = foregroundTools(
        post = { dispatch(it) },
        active = { foreground },
        info = { observed += "info"; JSONObject().put("batteryPercent", 80) },
        display = { observed += "read"; calculator.display },
        press = { key -> observed += key; calculator.press(key); true },
    ).associateBy { it.name }

    private fun invoke(name: String, input: JSONObject = JSONObject(), deadline: Long = System.currentTimeMillis() + 5000) =
        tools.getValue(name).execute(input, DeviceCall("operation", deadline) { connected })

    @Test fun readsAndPressesOnlyTheListedCalculatorKeys() {
        assertEquals(setOf("phone_info", "calculator_read", "calculator_press"), tools.keys)
        assertEquals(80, JSONObject(invoke("phone_info").text).getInt("batteryPercent"))
        assertEquals("7", invoke("calculator_press", JSONObject().put("key", "7")).text)
        val result = JSONObject(invoke("calculator_read").text)
        assertEquals("7", result.getString("display"))
        val schema = tools.getValue("calculator_press").inputSchema
        val keys = schema.getJSONObject("properties").getJSONObject("key").getJSONArray("enum")
        assertEquals(keys.toString(), result.getJSONArray("keys").toString())
        for (bad in listOf("stop", "7+8", 7)) {
            assertTrue(invoke("calculator_press", JSONObject().put("key", bad)).isError)
        }
        assertEquals(listOf("info", "7", "read", "read"), observed)
    }

    @Test fun rechecksVisibilityAndConnectionAfterDispatch() {
        val input = JSONObject().put("key", "1")
        dispatch = { foreground = false; it.run() }
        assertTrue(invoke("calculator_press", input).isError)
        assertTrue(invoke("phone_info").isError)
        foreground = true
        dispatch = { connected = false; it.run() }
        assertTrue(invoke("calculator_press", input).isError)
        assertTrue(invoke("calculator_read").isError)
        assertTrue(observed.isEmpty())
    }

    @Test fun expiredAndTimedOutWorkCannotPressLater() {
        val input = JSONObject().put("key", "2")
        assertTrue(invoke("calculator_press", input, 1L).isError)
        lateinit var queued: Runnable
        dispatch = { queued = it }
        assertTrue(invoke("calculator_press", input, System.currentTimeMillis() + 20).isError)
        queued.run()
        assertTrue(observed.isEmpty())
    }
}
