package dev.pma.link

import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.*
import org.junit.Test
import java.io.IOException
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger

private fun id() = UUID.randomUUID().toString()
private const val endpoint = "wss://example.test/v1/device-link"
private val deviceId = id()
private val ticket = "a".repeat(43)

private class Peer(private val request: Request, private val listener: WebSocketListener) : WebSocket {
    val route = id()
    val output = LinkedBlockingQueue<String>()
    var stopped = false
    override fun request() = request
    override fun queueSize() = 0L
    override fun send(text: String) = !stopped && output.offer(text)
    override fun send(bytes: ByteString) = error("Unexpected binary send")
    override fun close(code: Int, reason: String?) = true.also { stopped = true }
    override fun cancel() { stopped = true }

    fun open(): JSONArray {
        val response = Response.Builder().request(request).protocol(Protocol.HTTP_1_1).code(101).message("OK").build()
        listener.onOpen(this, response)
        return JSONArray(output.remove())
    }
    fun frame(msg: JSONObject) = listener.onMessage(this, msg.toString())
    fun ready(collect: List<String> = emptyList(), host: Boolean = false) =
        frame(JSONObject().put("type", "ready").put("connectionId", route).put("collect", JSONArray(collect)).put("hostMcp", host))
    fun run(
        operation: String = id(), tool: String = "probe", args: JSONObject = JSONObject(),
        deadline: Long = System.currentTimeMillis() + 5000, connection: String = route, action: String = "invoke"
    ) = frame(JSONObject().put("type", "run").put("id", operation).put("connectionId", connection)
        .put("deadline", deadline).put("action", action).put("args", JSONObject().put("tool", tool).put("arguments", args)))
    fun received(operation: String) =
        frame(JSONObject().put("type", "received").put("connectionId", route).put("id", operation))
    fun reply() = JSONObject(checkNotNull(output.poll(3, SECONDS)))
    fun drop() = listener.onFailure(this, IOException("Temporary disconnect"), null)
    fun revoke() = listener.onClosing(this, 4001, "Revoked")
}

private class Connections : WebSocket.Factory {
    val peers = LinkedBlockingQueue<Peer>()
    override fun newWebSocket(request: Request, listener: WebSocketListener) = Peer(request, listener).also { peers.add(it) }
    fun next(): Peer = checkNotNull(peers.poll(3, SECONDS))
}

class DeviceLinkTest {
    private val peers = Connections()
    private val calls = AtomicInteger()
    private val states = LinkedBlockingQueue<LinkState>()
    private var saved = ""
    private val probe = DeviceTool("probe", "Probe") { _, _ -> ToolResult("pulse-" + calls.incrementAndGet()) }

    private fun link(
        identity: String = "local", tool: DeviceTool = probe, save: (String) -> Unit = { saved = it }
    ) = DeviceLink(identity, listOf(tool), save, { states.add(it) }, peers)

    @Test fun bindsEnrollmentToIdentityAndDeclarationAndDoesNotStoreTicket() {
        val first = link().use {
            it.pair(endpoint, deviceId, ticket)
            val peer = peers.next()
            val request = peer.request()
            assertEquals("https://example.test/v1/device-link/" + deviceId, request.url.toString())
            assertEquals("stdio", request.header("X-PMA-Actions"))
            assertEquals("false", request.header("X-PMA-Writable"))
            assertEquals(ticket, request.header("X-PMA-Pairing"))
            assertEquals("probe", peer.open().getJSONObject(0).getString("name"))
            assertEquals("", saved)
            peer.ready()
            assertTrue(saved.isNotBlank() && ticket !in saved)
            request
        }
        for (other in listOf(link("another"), link(tool = DeviceTool("probe", "Changed", execute = probe.execute)))) {
            other.use { assertThrows(IllegalArgumentException::class.java) { it.connect(saved) } }
        }
        link().use {
            val changed = JSONObject(saved).put("endpoint", "wss://elsewhere.test/v1/device-link")
            assertThrows(IllegalArgumentException::class.java) { it.connect(changed.toString()) }
        }
        assertTrue(peers.peers.isEmpty())
        link(save = { error("Unexpected second pairing") }).use {
            it.connect(saved)
            val peer = peers.next()
            assertEquals(first.header("Authorization"), peer.request().header("Authorization"))
            assertNotEquals(first.header("X-PMA-Boot"), peer.request().header("X-PMA-Boot"))
            assertNull(peer.request().header("X-PMA-Pairing"))
            peer.open()
            peer.ready()
            peer.revoke()
            assertEquals(LinkState.REJECTED, states.last())
        }
    }

    @Test fun rejectsInvalidEndpointsBeforeOpeningASocket() {
        for (url in listOf("ws://example.test/v1/device-link", "wss://user@example.test/v1/device-link",
            "https://example.test/v1/device-link", endpoint + "?id=1", endpoint + "#x", endpoint + "/wrong")) {
            link().use { assertThrows(IllegalArgumentException::class.java) { it.pair(url, deviceId, ticket) } }
        }
        link().use { assertThrows(IllegalArgumentException::class.java) { it.pair(endpoint, deviceId, "short") } }
        assertTrue(peers.peers.isEmpty())
    }

    @Test fun failedPairingNeverRetriesOrAdmitsWork() {
        for (failure in listOf("lost", "wrong mode", "cannot save")) {
            link(save = { error("Could not save") }).use {
                it.pair(endpoint, deviceId, ticket)
                val peer = peers.next()
                peer.open()
                if (failure == "lost") peer.drop() else peer.ready(host = failure == "wrong mode")
                peer.run()
                assertTrue(peer.stopped)
                assertEquals(LinkState.FAILED, states.last())
                assertEquals(0, calls.get())
            }
        }
        assertFalse(states.contains(LinkState.RECONNECTING))
    }

    @Test fun refusesExpiredUnknownDuplicateOrMisroutedCommands() {
        link().use {
            it.pair(endpoint, deviceId, ticket)
            val peer = peers.next()
            peer.open()
            peer.ready()
            peer.run(deadline = 1)
            peer.run(tool = "other")
            peer.run(args = JSONObject().put("extra", "text"))
            repeat(3) { assertTrue(peer.reply().getBoolean("isError")) }
            assertEquals(0, calls.get())
            val op = id()
            peer.run(op)
            val reply = peer.reply()
            assertEquals(op, reply.getString("id"))
            assertEquals("pulse-1", reply.getString("text"))
            peer.received(op)
            peer.run(op)
            assertTrue(peer.stopped)
        }
        for (wrongAction in listOf(true, false)) {
            link().use {
                it.connect(saved)
                val peer = peers.next()
                peer.open()
                peer.ready()
                if (wrongAction) peer.run(action = "exec") else peer.run(connection = id())
                assertTrue(peer.stopped)
            }
        }
        assertEquals(1, calls.get())
    }

    @Test fun longConnectionSurvivesManyReceiptsAndLateAcknowledgements() {
        link().use {
            it.pair(endpoint, deviceId, ticket)
            val peer = peers.next()
            peer.open()
            peer.ready()
            peer.received(id())
            val first = id()
            repeat(65_537) { i ->
                val op = if (i == 0) first else id()
                peer.run(op, deadline = System.currentTimeMillis() + 60_000)
                assertFalse(peer.reply().getBoolean("isError"))
                peer.received(op)
            }
            assertEquals(65_537, calls.get())
            assertFalse(peer.stopped)
            peer.run(first)
            assertTrue(peer.stopped)
            assertEquals(65_537, calls.get())
        }
    }

    @Test fun reconnectOnlyCollectsTheOriginalReply() {
        link().use {
            it.pair(endpoint, deviceId, ticket)
            val first = peers.next()
            first.open()
            first.ready()
            val op = id()
            first.run(op)
            assertEquals("pulse-1", first.reply().getString("text"))
            first.drop()
            val next = peers.next()
            assertNull(next.request().header("X-PMA-Pairing"))
            assertEquals(first.request().header("X-PMA-Boot"), next.request().header("X-PMA-Boot"))
            next.open()
            next.ready(listOf(op))
            assertEquals("pulse-1", next.reply().getString("text"))
            first.run()
            first.drop()
            assertFalse(next.stopped)
            next.received(op)
            next.run(op)
            assertTrue(next.stopped)
            assertEquals(1, calls.get())
        }
    }

    @Test fun stopAndExpiryInvalidateOutstandingUiActions() {
        for (manual in listOf(true, false)) {
            val started = CountDownLatch(1)
            val ended = CountDownLatch(1)
            val tool = DeviceTool("probe", "Wait") { _, call ->
                started.countDown()
                try { Thread.sleep(5000) } catch (_: InterruptedException) { /* SDK requested stop */ }
                if (call.isActive()) calls.incrementAndGet()
                ended.countDown()
                ToolResult("Late")
            }
            link(tool = tool).use {
                it.pair(endpoint, deviceId, ticket)
                val peer = peers.next()
                peer.open()
                peer.ready()
                peer.run(deadline = System.currentTimeMillis() + if (manual) 10000 else 300)
                assertTrue(started.await(2, SECONDS))
                if (manual) it.close() else assertTrue(peer.reply().getBoolean("isError"))
                assertTrue(ended.await(2, SECONDS))
                assertEquals(0, calls.get())
                assertTrue(peer.output.isEmpty())
            }
        }
    }

    @Test fun lossDoesNotMoveQueuedWorkToTheNewConnection() {
        val started = CountDownLatch(1)
        val release = CountDownLatch(1)
        val tool = DeviceTool("probe", "Wait") { _, call ->
            calls.incrementAndGet()
            started.countDown()
            check(release.await(3, SECONDS))
            ToolResult(if (call.isActive()) "active" else "inactive")
        }
        link(tool = tool).use {
            it.pair(endpoint, deviceId, ticket)
            val first = peers.next()
            first.open()
            first.ready()
            val a = id()
            val b = id()
            first.run(a)
            assertTrue(started.await(2, SECONDS))
            first.run(b)
            first.drop()
            val next = peers.next()
            next.open()
            next.ready(listOf(a, b))
            release.countDown()
            assertEquals("inactive", next.reply().getString("text"))
            assertTrue(next.reply().getBoolean("isError"))
            assertEquals(1, calls.get())
        }
    }

    @Test fun validatesFrozenArgumentsAndBoundsProviderResults() {
        val input = JSONObject(
            """{"type":"object","properties":{"key":{"type":"string","enum":["+"]}},
                "required":["key"],"additionalProperties":false}"""
        )
        val tool = DeviceTool("probe", "One key", input) { _, _ ->
            if (calls.incrementAndGet() == 1) error("private details")
            ToolResult("测".repeat(12000))
        }
        link(tool = tool).use {
            input.getJSONObject("properties").getJSONObject("key").remove("enum")
            it.pair(endpoint, deviceId, ticket)
            val peer = peers.next()
            peer.open()
            peer.ready()
            peer.run(args = JSONObject().put("key", "x"))
            assertTrue(peer.reply().getBoolean("isError"))
            assertEquals(0, calls.get())
            repeat(2) {
                peer.run(args = JSONObject().put("key", "+"))
                val reply = peer.reply()
                assertTrue(reply.getBoolean("isError"))
                assertTrue(reply.getString("text").contains("unknown"))
                assertFalse(reply.toString().contains("private details"))
            }
            assertEquals(2, calls.get())
        }
    }
}
