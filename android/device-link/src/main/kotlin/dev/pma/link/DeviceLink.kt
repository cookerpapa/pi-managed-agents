package dev.pma.link

import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import org.json.JSONArray
import org.json.JSONObject
import java.io.Closeable
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.Future
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit.MILLISECONDS
import java.util.concurrent.TimeUnit.SECONDS

enum class LinkState { CONNECTING, CONNECTED, RECONNECTING, DISCONNECTED, REJECTED, FAILED }

/**
 * One foreground session. Use a new link for each explicit start. Save the opaque enrollment
 * synchronously in onPaired, throwing if persistence fails. Callbacks may run off the UI thread.
 */
class DeviceLink internal constructor(
    private val identity: String,
    tools: List<DeviceTool>,
    private val onPaired: (String) -> Unit,
    private val onState: (LinkState) -> Unit,
    private val sockets: WebSocket.Factory
) : Closeable {
    constructor(
        identity: String, tools: List<DeviceTool>, onPaired: (String) -> Unit, onState: (LinkState) -> Unit
    ) : this(identity, tools, onPaired, onState, OkHttpClient.Builder()
        .followRedirects(false).followSslRedirects(false).retryOnConnectionFailure(false)
        .pingInterval(30, SECONDS).build())

    private val catalog = Catalog(tools)
    private val boot = nonce()
    // A foreground provider may manipulate one UI. Preserve wire order and bound waiting actions.
    private val workers = ThreadPoolExecutor(1, 1, 0L, MILLISECONDS, ArrayBlockingQueue(8)) {
        Thread(it, "device-tool").apply { isDaemon = true }
    }
    private val timer = ScheduledThreadPoolExecutor(1) { Thread(it, "device-link").apply { isDaemon = true } }
        .apply { removeOnCancelPolicy = true }
    private val used = linkedMapOf<String, Long>()
    private var watermark = 0L
    private val pending = mutableMapOf<String, Job>()
    private var enrollment: Enrollment? = null
    private var pairing: String? = null
    private var socket: WebSocket? = null
    private var connection: String? = null
    private var handshake: Future<*>? = null
    private var delayMs = 500L
    private var stopped = false

    private class Job(var destination: String) {
        var result: ToolResult? = null
        var worker: Future<*>? = null
        var timeout: Future<*>? = null
    }

    fun pair(endpoint: String, deviceId: String, ticket: String) = start(ticket) {
        require(token.matches(ticket))
        Enrollment(endpoint, deviceId, identity, catalog.text)
    }

    fun connect(enrollment: String) = start(null) { Enrollment.restore(enrollment, identity, catalog.text) }

    @Synchronized
    private fun start(ticket: String?, load: () -> Enrollment) {
        check(!stopped && enrollment == null)
        enrollment = try { load() } catch (_: Exception) { throw IllegalArgumentException("Invalid device enrollment") }
        pairing = ticket
        onState(LinkState.CONNECTING)
        dial()
    }

    @Synchronized
    private fun dial() {
        if (stopped) return
        val data = checkNotNull(enrollment)
        try {
            val request = Request.Builder().url(data.url)
                .header("Authorization", "Bearer " + data.bearer)
                .header("X-PMA-Boot", boot)
                .header("X-PMA-Writable", "false")
                .header("X-PMA-Actions", "stdio")
            pairing?.let { request.header("X-PMA-Pairing", it) }
            val current = sockets.newWebSocket(request.build(), listener)
            socket = current
            handshake = timer.schedule({
                synchronized(this) { if (connection == null) disconnected(current) }
            }, 12, SECONDS)
        } catch (_: Exception) {
            stop(LinkState.FAILED)
        }
    }

    private val listener = object : WebSocketListener() {
        override fun onOpen(webSocket: WebSocket, response: Response) = event(webSocket) {
            check(webSocket.send(catalog.text))
        }
        override fun onMessage(webSocket: WebSocket, text: String) = event(webSocket) {
            require(text.bytes() <= 36 * 1024)
            val frame = JSONObject(text)
            val route = frame.get("connectionId") as String
            require(uuid.matches(route))
            if (connection == null) {
                require(frame.opt("type") == "ready" && frame.opt("hostMcp") == false)
                ready(route, frame.getJSONArray("collect"))
            } else {
                val id = frame.get("id") as String
                require(route == connection && uuid.matches(id))
                when (frame.get("type")) {
                    "run" -> {
                        require(id !in pending)
                        require(frame.opt("action") == "invoke" && !frame.has("ticket"))
                        val expiry = frame.get("deadline")
                        require(expiry is Long || expiry is Int)
                        invoke(webSocket, route, id, (expiry as Number).toLong(), frame.getJSONObject("args"))
                    }
                    "received" -> {
                        if (pending[id]?.result != null && pending[id]?.destination == route) pending.remove(id)
                    }
                    else -> error("Unexpected device message")
                }
            }
        }
        override fun onMessage(webSocket: WebSocket, bytes: ByteString) = event(webSocket) { stop(LinkState.FAILED) }
        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) =
            disconnected(webSocket, response?.code)
        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) = disconnected(webSocket, code)
        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) = disconnected(webSocket, code)
    }

    @Synchronized
    private fun event(current: WebSocket, handle: () -> Unit) {
        if (current !== socket) return
        try { handle() } catch (_: Exception) { stop(LinkState.FAILED) }
    }

    // A new socket may collect an old reply. Never give the same invocation a new lifetime.
    private fun remember(id: String, deadline: Long? = null): Boolean {
        watermark = maxOf(watermark, System.currentTimeMillis())
        val entries = used.entries.iterator()
        while (entries.hasNext()) {
            if (entries.next().value > watermark) break
            entries.remove()
        }
        require(id !in used)
        val until = watermark + 60_000
        if (deadline != null && (deadline <= watermark || deadline > until)) return false
        used[id] = until
        return true
    }

    private fun ready(route: String, collect: JSONArray) {
        require(collect.length() <= 8 && (pairing == null || collect.length() == 0))
        val ids = (0 until collect.length()).map { collect.get(it) as String }
        require(ids.distinct().size == ids.size && ids.all { uuid.matches(it) })
        handshake?.cancel(false)
        if (pairing != null) {
            onPaired(checkNotNull(enrollment).stored)
            pairing = null
            if (stopped) return
        }
        connection = route
        delayMs = 500
        for (id in ids) {
            // A reconnect may recover a result. It never starts or reauthorizes the original action.
            if (id !in used) remember(id)
            val job = pending[id]
            if (job == null) reply(id, unknown)
            else {
                job.destination = route
                job.result?.let { reply(id, it) }
            }
        }
        if (connection == route) onState(LinkState.CONNECTED)
    }

    private fun invoke(current: WebSocket, route: String, id: String, deadline: Long, args: JSONObject) {
        val execute = catalog.resolve(args)
        if (!remember(id, deadline) || execute == null || pending.size >= 8) {
            reply(id, ToolResult("Device request expired or denied.", true))
            return
        }
        val job = Job(route)
        pending[id] = job
        val call = DeviceCall(id, deadline) {
            synchronized(this) {
                current === socket && pending[id] === job && job.result == null && System.currentTimeMillis() < deadline
            }
        }
        job.timeout = timer.schedule({ finish(id, job, unknown, timedOut = true) }, deadline - System.currentTimeMillis(), MILLISECONDS)
        job.worker = workers.submit {
            val result = try {
                if (call.isActive()) execute(call) else unknown
            } catch (_: Exception) { unknown }
            val valid = result.text.length <= 32768 && result.text.bytes() <= 32768 &&
                result.text.validText() && System.currentTimeMillis() < deadline
            finish(id, job, if (valid) result else unknown)
        }
    }

    @Synchronized
    private fun finish(id: String, job: Job, result: ToolResult, timedOut: Boolean = false) {
        if (pending[id] !== job || job.result != null) return
        job.result = result
        if (timedOut) job.worker?.cancel(true) else job.timeout?.cancel(false)
        timer.schedule({ synchronized(this) { pending.remove(id) } }, 6, SECONDS)
        if (job.destination == connection) reply(id, result)
    }

    private fun reply(id: String, result: ToolResult) {
        val data = JSONObject().put("id", id).put("text", result.text).put("isError", result.isError)
        socket?.let { if (!it.send(data.toString())) disconnected(it) }
    }

    @Synchronized
    private fun disconnected(current: WebSocket, code: Int? = null) {
        if (current !== socket) return
        socket = null
        connection = null
        handshake?.cancel(false)
        current.cancel()
        when {
            code == 4001 || code == 4003 || (code != null && code in 300..499) -> stop(LinkState.REJECTED)
            pairing != null -> stop(LinkState.FAILED)
            else -> {
                timer.schedule({ dial() }, delayMs, MILLISECONDS)
                delayMs = minOf(30000L, delayMs * 2)
                onState(LinkState.RECONNECTING)
            }
        }
    }

    @Synchronized
    private fun stop(state: LinkState) {
        if (stopped) return
        stopped = true
        val current = socket
        socket = null
        connection = null
        enrollment = null
        pairing = null
        pending.clear()
        used.clear()
        timer.shutdownNow()
        workers.shutdownNow()
        current?.cancel()
        if (sockets is OkHttpClient) {
            sockets.connectionPool.evictAll()
            sockets.dispatcher.executorService.shutdown()
        }
        onState(state)
    }

    override fun close() = stop(LinkState.DISCONNECTED)

    private companion object {
        val unknown = ToolResult("Device result unknown. Inspect before repeating the operation.", true)
    }
}
