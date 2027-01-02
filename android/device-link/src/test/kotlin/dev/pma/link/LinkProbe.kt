package dev.pma.link

import org.json.JSONObject
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.system.exitProcess

/** Disposable JVM peer used only by the gateway integration lab. */
object LinkProbe {
    @JvmStatic
    fun main(args: Array<String>) {
        val ready = AtomicBoolean()
        val count = AtomicInteger()
        val pulse = DeviceTool("pulse", "Count a test pulse") { _, call ->
            check(call.isActive())
            ToolResult("pulse-" + count.incrementAndGet())
        }
        val link = DeviceLink("link-probe", listOf(pulse), onPaired = {}, onState = {
            if (it == LinkState.CONNECTED && ready.compareAndSet(false, true)) println("READY")
        })
        try {
            val input = System.`in`.bufferedReader()
            val data = JSONObject(input.readLine())
            link.pair(data.getString("endpoint"), data.getString("deviceId"), data.getString("ticket"))
            while (input.readLine() != null) { /* EOF releases this peer. */ }
        } catch (_: Exception) {
            link.close()
            exitProcess(1)
        }
        link.close()
    }
}
