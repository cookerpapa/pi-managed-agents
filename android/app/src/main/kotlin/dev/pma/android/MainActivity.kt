package dev.pma.android

import android.app.Activity
import android.app.AlertDialog
import android.graphics.Color
import android.graphics.Typeface
import android.graphics.drawable.GradientDrawable
import android.graphics.drawable.RippleDrawable
import android.content.res.ColorStateList
import android.os.Bundle
import android.text.InputType
import android.util.AtomicFile
import android.view.Gravity
import android.view.View
import android.view.WindowInsets
import android.view.inputmethod.InputMethodManager
import android.widget.Button
import android.widget.EditText
import android.widget.ImageView
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import dev.pma.link.DeviceLink
import dev.pma.link.LinkState
import java.io.File

private const val INK = 0xff112d2a.toInt()
private const val JADE = 0xff006e56.toInt()
private const val MUTED = 0xff506664.toInt()
private const val MINT = 0xffd7f6e9.toInt()

class MainActivity : Activity() {
    private val storage by lazy { AtomicFile(File(noBackupFilesDir, "link")) }
    private var link: DeviceLink? = null
    private var state = LinkState.DISCONNECTED
    private var resumed = false
    private var generation = 0
    private val calculator = Calculator()
    private val pad = mutableMapOf<String, Button>()
    private lateinit var panel: LinearLayout
    private lateinit var status: TextView
    private lateinit var screen: TextView
    private lateinit var scroller: ScrollView
    private var saved: String? = null

    private fun dp(n: Int) = (n * resources.displayMetrics.density + 0.5f).toInt()
    private fun surface(tint: Int, radius: Int = 14) = GradientDrawable().apply {
        setColor(tint)
        cornerRadius = dp(radius).toFloat()
    }

    private fun <T : View> LinearLayout.put(v: T, gap: Int = 0, height: Int = -2, weight: Float = 0f): T {
        val lp = LinearLayout.LayoutParams(if (weight > 0f) 0 else -1, if (height > 0) dp(height) else height, weight)
        if (weight == 0f) lp.topMargin = dp(gap) else lp.marginStart = dp(gap)
        addView(v, lp)
        return v
    }

    private fun label(value: String, size: Int = 15, color: Int = INK, bold: Boolean = false) =
        TextView(this).apply {
            text = value
            textSize = size.toFloat()
            setTextColor(color)
            if (bold) typeface = Typeface.DEFAULT_BOLD
            setLineSpacing(dp(2).toFloat(), 1f)
        }

    private fun button(title: String, bg: Int = JADE, fg: Int = Color.WHITE, action: () -> Unit) =
        Button(this).apply {
            text = title
            isAllCaps = false
            setTextColor(fg)
            textSize = 16f
            setPadding(dp(6), 0, dp(6), 0)
            background = RippleDrawable(ColorStateList.valueOf(0x2291ac9c), surface(bg), null)
            stateListAnimator = null
            setOnClickListener { action() }
        }

    override fun onCreate(bundle: Bundle?) {
        super.onCreate(bundle)
        scroller = ScrollView(this).apply {
            isFillViewport = true
            isSaveEnabled = false
            setOnApplyWindowInsetsListener { view, insets ->
                if (android.os.Build.VERSION.SDK_INT >= 30) {
                    val bars = insets.getInsets(WindowInsets.Type.systemBars() or WindowInsets.Type.ime() or WindowInsets.Type.displayCutout())
                    view.setPadding(bars.left, bars.top, bars.right, bars.bottom)
                }
                insets
            }
        }
        if (android.os.Build.VERSION.SDK_INT in 30..34) window.setDecorFitsSystemWindows(false)
        val body = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(22), dp(20), dp(22), dp(20))
        }
        scroller.addView(body)
        val header = body.put(LinearLayout(this).apply { gravity = Gravity.CENTER_VERTICAL })
        header.addView(ImageView(this).apply { setImageResource(R.drawable.ic_device) }, dp(36), dp(36))
        header.put(label("Pi 设备", 20, INK, true), gap = 10, weight = 1f)
        status = header.put(label("", 13, JADE, true), weight = 0.72f).apply { gravity = Gravity.CENTER }
        panel = body.put(LinearLayout(this).apply { orientation = LinearLayout.VERTICAL }, 22)
        setContentView(scroller)
        showPairing()
    }

    private fun field(title: String, placeholder: String, hidden: Boolean = false): EditText {
        val name = panel.put(label(title, 14, INK, true), 16)
        return panel.put(EditText(this), 6).apply {
            id = View.generateViewId()
            name.labelFor = id
            importantForAutofill = View.IMPORTANT_FOR_AUTOFILL_NO_EXCLUDE_DESCENDANTS
            isSaveEnabled = false
            hint = placeholder
            setSingleLine(true)
            setTextSize(15f)
            setPadding(dp(14), dp(13), dp(14), dp(13))
            setTextColor(INK)
            setHintTextColor(0xff667a78.toInt())
            inputType = InputType.TYPE_CLASS_TEXT or if (hidden) InputType.TYPE_TEXT_VARIATION_PASSWORD else InputType.TYPE_TEXT_VARIATION_URI
            imeOptions = android.view.inputmethod.EditorInfo.IME_FLAG_NO_PERSONALIZED_LEARNING
            background = surface(Color.WHITE).apply { setStroke(dp(1), 0xffcedbd8.toInt()) }
        }
    }

    private fun showPairing(error: String? = null) {
        panel.removeAllViews()
        pad.clear()
        scroller.scrollTo(0, 0)
        val known = storage.baseFile.exists()
        saved = if (known) runCatching { storage.readFully().decodeToString() }.getOrNull() else null
        status.text = if (known) "已断开" else "未配对"
        status.background = surface(0xffe5ebea.toInt(), 18)
        status.setPadding(0, dp(6), 0, dp(6))
        panel.put(label(if (known) "连接云端助手" else "配对云端助手", 26, INK, true))
        panel.put(label("连接后，获授权的助手可读取窗口尺寸和电量，操作本页计算器。离开应用即断开。", 15, MUTED), 8)
        if (error != null) panel.put(label(error, 14, 0xffa52e24.toInt()), 12)
        if (known) {
            if (saved != null) panel.put(button("连接") { startLink() }, 22, 52)
            else panel.put(label("无法读取本机凭据，请移除后重新配对。"), 12)
            panel.put(button("移除本机配对", Color.TRANSPARENT, MUTED) {
                AlertDialog.Builder(this).setTitle("移除本机配对？")
                    .setMessage("此操作会删除本机凭据。要撤销云端授权，请在网页的「设备与审批」中移除该设备。")
                    .setNegativeButton("取消", null).setPositiveButton("移除") { _, _ ->
                        storage.delete()
                        showPairing()
                    }.show()
            }, 10, 48)
            return
        }
        val endpoint = field("网关地址", "wss://example.org/v1/device-link")
        val device = field("设备 ID", "网页生成的设备编号")
        val ticket = field("一次性配对码", "有效期 5 分钟", hidden = true)
        panel.put(button("配对并连接") {
            val url = endpoint.text.toString().trim()
            val id = device.text.toString().trim()
            val token = ticket.text.toString().trim()
            when {
                !url.startsWith("wss://") || !url.endsWith("/v1/device-link") -> endpoint.error = "请填写完整的 WSS 地址"
                !Regex("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}").matches(id) -> device.error = "请核对设备 ID"
                !Regex("[A-Za-z0-9_-]{43}").matches(token) -> ticket.error = "请核对配对码"
                else -> {
                    ticket.text.clear()
                    getSystemService(InputMethodManager::class.java)?.hideSoftInputFromWindow(ticket.windowToken, 0)
                    startLink(url, id, token)
                }
            }
        }, 22, 52)
        panel.put(label("在网页打开「设备与审批 → 配对设备」。只连接你信任的网关，配对码请勿发给助手。", 14, MUTED), 16)
    }

    private fun startLink(url: String = "", id: String = "", ticket: String = "") {
        if (link != null || !resumed) return
        val family = ++generation
        val tools = phoneTools(this,
            { resumed && generation == family && state == LinkState.CONNECTED },
            { screen.text.toString() },
            { key -> pad[key]?.let { it.isShown && it.isEnabled && it.getGlobalVisibleRect(android.graphics.Rect()) && it.performClick() } ?: false }
        )
        val current = DeviceLink("pma-android-v1", tools, { enrollment ->
            val stream = storage.startWrite()
            try {
                stream.write(enrollment.toByteArray())
                storage.finishWrite(stream)
            } catch (failure: Exception) {
                storage.failWrite(stream)
                throw failure
            }
        }, { event -> runOnUiThread {
            if (generation == family) update(event)
        } })
        link = current
        try {
            saved?.let { current.connect(it) } ?: current.pair(url, id, ticket)
        } catch (_: IllegalArgumentException) {
            disconnect("连接信息不匹配，请核对地址或重新配对。")
        }
    }

    private fun update(event: LinkState) {
        state = event
        when (event) {
            LinkState.CONNECTING, LinkState.RECONNECTING -> {
                status.text = if (event == LinkState.CONNECTING) "连接中" else "重新连接中"
                status.background = surface(0xffffecd4.toInt(), 18)
                panel.removeAllViews()
                panel.put(label("正在连接网关…", 21, INK, true))
                panel.put(button("停止连接") { disconnect() }, 16, 52)
            }
            LinkState.CONNECTED -> showCalculator()
            LinkState.REJECTED -> disconnect("网关拒绝了连接。请检查配对码是否过期，或在网页核对设备授权。")
            LinkState.FAILED -> disconnect("连接失败。请检查网络、网关地址与证书后重试。")
            LinkState.DISCONNECTED -> disconnect()
        }
    }

    private fun disconnect(error: String? = null) {
        generation++
        state = LinkState.DISCONNECTED
        val previous = link
        link = null
        previous?.close()
        showPairing(error)
    }

    private fun showCalculator() {
        panel.removeAllViews()
        pad.clear()
        scroller.scrollTo(0, 0)
        status.text = "●  已连接"
        status.background = surface(MINT, 18)
        val row = panel.put(LinearLayout(this).apply { gravity = Gravity.CENTER_VERTICAL })
        row.put(label("计算器", 24, INK, true), weight = 1f)
        row.put(button("断开连接", 0xffffe9e5.toInt(), 0xff9d3026.toInt()) { disconnect() }, weight = 0.7f, height = 48)
        screen = panel.put(label(calculator.display, 42, INK), 16, 100).apply {
            gravity = Gravity.END or Gravity.CENTER_VERTICAL
            typeface = Typeface.MONOSPACE
            setSingleLine(true)
            setAutoSizeTextTypeUniformWithConfiguration(16, 42, 2, android.util.TypedValue.COMPLEX_UNIT_SP)
            setPadding(dp(16), 0, dp(16), 0)
            background = surface(Color.WHITE)
        }
        val labels = mapOf("back" to "⌫", "/" to "÷", "*" to "×", "-" to "−")
        for (keys in Calculator.keys.chunked(4)) {
            val keysRow = panel.put(LinearLayout(this), 10)
            keys.forEachIndexed { index, key ->
                val primary = key == "="
                val numeric = key[0].isDigit() || key == "."
                val tone = if (primary) JADE else if (numeric) Color.WHITE else MINT
                pad[key] = keysRow.put(button(labels[key] ?: key, tone, if (primary) Color.WHITE else INK) {
                    calculator.press(key)
                    screen.text = calculator.display
                }.apply { textSize = 21f }, if (index == 0) 0 else 10, 58, if (key == "0") 3.32f else 1f)
            }
        }
        panel.put(label("在网页授权此助手即可使用。只有这一页在前台时才接受操作。", 14, MUTED), 15)
    }

    override fun onResume() {
        super.onResume()
        resumed = true
    }

    override fun onPause() {
        resumed = false
        if (link != null) disconnect()
        super.onPause()
    }
}
