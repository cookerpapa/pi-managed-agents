package dev.pma.android

import android.app.Activity
import android.app.KeyguardManager
import android.os.BatteryManager
import android.os.Build
import android.os.PowerManager
import dev.pma.link.DeviceCall
import dev.pma.link.DeviceTool
import dev.pma.link.ToolResult
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import org.json.JSONArray
import org.json.JSONObject

fun phoneTools(
    activity: Activity,
    active: () -> Boolean,
    display: () -> String,
    press: (String) -> Boolean,
): List<DeviceTool> {
    val power = activity.getSystemService(PowerManager::class.java)
    val lock = activity.getSystemService(KeyguardManager::class.java)
    return foregroundTools(
        post = activity::runOnUiThread,
        active = {
            !activity.isFinishing && !activity.isDestroyed && activity.hasWindowFocus() &&
                power?.isInteractive == true && lock != null && !lock.isKeyguardLocked && !lock.isDeviceLocked &&
                active()
        },
        info = {
            val bounds = if (Build.VERSION.SDK_INT >= 30) activity.windowManager.currentWindowMetrics.bounds else null
            val view = activity.window.decorView
            val battery = activity.getSystemService(BatteryManager::class.java)
                ?.getIntProperty(BatteryManager.BATTERY_PROPERTY_CAPACITY)
            JSONObject()
                .put("windowWidthPx", bounds?.width() ?: view.width)
                .put("windowHeightPx", bounds?.height() ?: view.height)
                .put("batteryPercent", battery?.takeIf { it in 0..100 } ?: JSONObject.NULL)
        },
        display = display,
        press = press,
    )
}

internal fun foregroundTools(
    post: (Runnable) -> Unit,
    active: () -> Boolean,
    info: () -> JSONObject,
    display: () -> String,
    press: (String) -> Boolean,
): List<DeviceTool> {
    fun onScreen(call: DeviceCall, action: () -> ToolResult): ToolResult {
        // A task can wait behind a local Stop or outlive the connection that delivered it.
        val task = FutureTask {
            if (!active() || !call.isActive() || System.currentTimeMillis() >= call.deadline)
                ToolResult("Phone session inactive or request expired.", true)
            else action()
        }
        post(task)
        return try {
            task.get(call.deadline - System.currentTimeMillis(), TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            ToolResult("Interrupted. Outcome unknown.", true)
        } catch (_: TimeoutException) {
            ToolResult("Timed out. Outcome unknown.", true)
        } catch (_: ExecutionException) {
            ToolResult("Phone action failed. Outcome unknown.", true)
        } finally {
            task.cancel(false)
        }
    }

    val keySchema = JSONObject(
        """{"type":"object","properties":{"key":{"type":"string","enum":${JSONArray(Calculator.keys)}}},
            "required":["key"],"additionalProperties":false}"""
    )
    return listOf(
        DeviceTool("phone_info", "Read the current app window size in pixels and battery percentage if available.") { _, call ->
            onScreen(call) { ToolResult(info().toString()) }
        },
        DeviceTool("calculator_read", "Read the visible in-app calculator display and supported keys.") { _, call ->
            onScreen(call) {
                ToolResult(JSONObject().put("display", display()).put("keys", JSONArray(Calculator.keys)).toString())
            }
        },
        DeviceTool("calculator_press", "Press one in-app calculator key and return the display. Operations run left to right.", keySchema) { args, call ->
            val key = args.opt("key")
            if (args.length() != 1 || key !is String || key !in Calculator.keys)
                ToolResult("Invalid calculator key.", true)
            else onScreen(call) {
                if (press(key)) ToolResult(display())
                else ToolResult("Calculator key unavailable.", true)
            }
        },
    )
}
