package dev.pma.link

import org.json.JSONObject
import java.net.URI
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

internal val uuid = Regex("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
internal val token = Regex("[A-Za-z0-9_-]{43}")
private val random = SecureRandom()
private val encoder = Base64.getUrlEncoder().withoutPadding()
internal fun nonce(): String = encoder.encodeToString(ByteArray(32).also(random::nextBytes))

/** Only the derived bearer is sent. The app stores the enrollment in private storage. */
internal class Enrollment(
    endpoint: String,
    deviceId: String,
    identity: String,
    catalog: String,
    seed: String = nonce()
) {
    val url: String
    val bearer: String
    val stored: String
    private val binding: String

    init {
        require(endpoint.length <= 2048 && uuid.matches(deviceId) && token.matches(seed))
        require(identity.isNotBlank() && identity.validText())
        val uri = URI(endpoint)
        require(uri.host != null && uri.rawUserInfo == null && uri.rawQuery == null && uri.rawFragment == null)
        require(uri.rawPath == "/v1/device-link" && (uri.port == -1 || uri.port in 1..65535))
        require(uri.scheme == "wss" || (uri.scheme == "ws" && uri.host in setOf("127.0.0.1", "[::1]", "::1")))
        url = endpoint + "/" + deviceId
        val scope = listOf("pma-device-v1", url, identity, catalog).joinToString("\u0000").toByteArray()
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(Base64.getUrlDecoder().decode(seed), "HmacSHA256"))
        bearer = encoder.encodeToString(mac.doFinal(scope))
        binding = encoder.encodeToString(MessageDigest.getInstance("SHA-256").digest(scope))
        stored = JSONObject().put("endpoint", endpoint).put("deviceId", deviceId).put("seed", seed)
            .put("scope", binding).toString()
    }

    companion object {
        fun restore(stored: String, identity: String, catalog: String): Enrollment {
            require(stored.length <= 4096)
            val data = JSONObject(stored)
            val result = Enrollment(data.get("endpoint") as String, data.get("deviceId") as String,
                identity, catalog, data.get("seed") as String)
            require(data.get("scope") == result.binding)
            return result
        }
    }
}
