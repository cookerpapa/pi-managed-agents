# Pi Device for Android

This trial connects an Android 9+ app directly to an existing Pi Managed Agents device gateway. The APK needs Internet access. It has no ADB, MCP, desktop bridge, accessibility service, screenshot permission, cloud model credentials or background service. The gateway must be reachable from the phone over a trusted WSS connection. A workstation loopback URL is usable only on that workstation.

## Pair and run

1. Follow the [gateway ingress guide](../docs/devices.md#run-a-gateway). Set the account service's public device address to `wss://your-domain/v1/device-link`. Forward the WebSocket upgrade with the original path, authorization, pairing and capability headers. Keep internal endpoints private.
2. In the web app open **设备与审批 → 配对设备 → 接入自定义工具设备**. Enter the WSS address, device UUID and five-minute ticket in Pi 设备. Do not send the ticket in chat. Tap **配对并连接**. The app saves its credential after the gateway accepts it. It uses app-private storage excluded from backups.
3. Review the three tools in the web app. Grant access to the intended assistant family and enable environment selection. Keep the device app in front. For manual approval, use a different screen for the web app. A Read Only agent cannot call tool-only actions.
4. Ask the assistant to select the device, get its window size and press C, 1, 2, +, 3, 0, = in order. Ask it to read the displayed result. Buttons act on this app's calculator only. User and agent share its current state.
5. **断开连接** or leaving the app stops the link. Returning to the app requires a fresh tap on **连接**. A brief network interruption while in front may reconnect. Only original replies can be collected. If the outcome is unknown, read the display before proposing any further action.
6. To retire a device revoke it in the web app and remove the saved enrollment on the phone. Removing a local credential does not delete a cloud grant.

| Action | Arguments | Output |
|---|---|---|
| `phone_info` | None | Current application window width and height in pixels and battery percentage, if available |
| `calculator_read` | None | Display and valid keys |
| `calculator_press` | `{"key":"+"}` for one key | Updated display. Operations run left to right |

## Build

Use JDK 21 and the Android SDK with platform 35 and build tools 35.0.0. Set `ANDROID_HOME`. From this directory run the pinned Gradle wrapper.

~~~sh
./gradlew :device-link:test :app:testDebugUnitTest :app:lintDebug :app:assembleDebug
~~~

The debug APK is in `app/build/outputs/apk/debug/`. For distribution build `:app:assembleRelease` and sign with an operator-owned key outside the repository. No test CA is bundled in either build.

## Reuse the Kotlin SDK

The [device-link module](device-link/src/main/kotlin/dev/pma/link/) targets Java 17. It has no dependency on Android views. Include the module from Gradle or build `:device-link:jar`. For the jar, add Kotlin stdlib 2.1.21 and OkHttp 4.12.0. Android provides org.json. On a JVM add org.json:json:20240303. Use the same JSON schema subset as the [Node SDK](../docs/device-sdk.md).

~~~kotlin
val tools = listOf(DeviceTool("measure", "Read this instrument") { _, call ->
    if (call.isActive()) ToolResult("23.5 mV")
    else ToolResult("Expired", isError = true)
})
val link = DeviceLink("instrument-v1", tools, ::storePrivately, ::onState)
link.pair(endpoint, deviceId, ticket)
~~~

Keep the identity and tool declarations stable. Persist the opaque enrollment synchronously on success, failing closed if storage fails. To reuse it, create a fresh link and call `connect(enrollment)`. Call `close()` on local stop. Check `call.isActive()` at the point of action and keep hardware safety checks on the device. Handlers run serially in arrival order on a worker thread. Never log the enrollment, ticket or signed request headers.

[PhoneTools](app/src/main/kotlin/dev/pma/android/PhoneTools.kt) demonstrates a provider that rechecks the current foreground window, lock state, operation and deadline on the main thread immediately before accessing the UI. [LinkProbe](device-link/src/test/kotlin/dev/pma/link/LinkProbe.kt) exercises the same connection without a phone. See [cross-language checks](../test/device-link/README.md#native-providers).
