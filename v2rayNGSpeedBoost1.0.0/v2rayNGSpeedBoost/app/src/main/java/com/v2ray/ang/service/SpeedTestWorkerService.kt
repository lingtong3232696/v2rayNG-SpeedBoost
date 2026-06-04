package com.v2ray.ang.service

import android.content.Context
import com.v2ray.ang.AppConfig
import com.v2ray.ang.core.CoreConfigManager
import com.v2ray.ang.core.CoreNativeManager
import com.v2ray.ang.dto.SpeedTestEvent
import com.v2ray.ang.handler.SettingsManager
import com.v2ray.ang.util.LogUtil
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import libv2ray.CoreCallbackHandler
import okhttp3.OkHttpClient
import okhttp3.Request
import okio.Buffer
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.ServerSocket
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Runs a batch of real download-speed tests independently.
 *
 * For each node:
 *  1. Delay is measured with the same outbound-delay path used by batch real-ping tests.
 *  2. A lightweight v2ray config with a single SOCKS5 inbound on a random local port
 *     is generated via [CoreConfigManager.getV2rayConfig4SpeedtestWithProxy].
 *  3. A fresh [libv2ray.CoreController] instance is started (independent of the running VPN service).
 *  4. OkHttp downloads [getSpeedTestUrl] through that SOCKS5 proxy for [getSpeedTestDurationSec]
 *     seconds, measuring throughput.
 *  5. The temporary core instance is stopped and the result is emitted as [SpeedTestEvent.Result].
 *
 * Concurrency is bounded to [SettingsManager.getSpeedTestConcurrency] (default 3, max 5).
 */
class SpeedTestWorkerService(
    private val context: Context,
    private val guids: List<String>,
    private val onEvent: (SpeedTestEvent) -> Unit = {}
) {
    private val job = SupervisorJob()
    private val concurrency = SettingsManager.getSpeedTestConcurrency()
    private val dispatcher = Executors.newFixedThreadPool(concurrency).asCoroutineDispatcher()
    private val scope = CoroutineScope(job + dispatcher + CoroutineName("SpeedTestBatchWorker"))

    private val remaining = AtomicInteger(0)

    fun start() {
        val jobs = guids.map { guid ->
            remaining.incrementAndGet()
            scope.launch {
                try {
                    val result = testNodeSpeed(guid)
                    onEvent(SpeedTestEvent.Result(guid, result.speedKbps, result.delayMillis))
                } catch (_: Throwable) {
                    onEvent(SpeedTestEvent.Result(guid, -1L, -1L))
                } finally {
                    val left = remaining.decrementAndGet()
                    onEvent(SpeedTestEvent.Progress("$left"))
                }
            }
        }

        scope.launch {
            try {
                joinAll(*jobs.toTypedArray())
                onEvent(SpeedTestEvent.Finish("0"))
            } catch (_: CancellationException) {
                onEvent(SpeedTestEvent.Finish("-1"))
            } finally {
                close()
            }
        }
    }

    fun cancel() {
        job.cancel()
    }

    // ─── Private implementation ──────────────────────────────────────────────

    private fun close() {
        try {
            dispatcher.close()
        } catch (_: Throwable) {
            // ignore
        }
    }

    /**
     * Test one node:
     *  - measures delay using the same path as real-ping
     *  - builds a config with a temporary SOCKS5 inbound
     *  - starts a fresh core instance
     *  - measures throughput via OkHttp
     *  - stops the core instance
     *
     * @return Download speed in Kbps, or -1 on any failure.
     */
    private fun testNodeSpeed(guid: String): SpeedTestResult {
        val delayMillis = measureRealDelay(guid)
        val localPort = allocateFreePort() ?: return SpeedTestResult(speedKbps = -1L, delayMillis = delayMillis)

        val configResult = CoreConfigManager.getV2rayConfig4SpeedtestWithProxy(context, guid, localPort)
        if (!configResult.status) {
            LogUtil.w(AppConfig.TAG, "SpeedTestWorker: config build failed for $guid: ${configResult.errorMessage}")
            return SpeedTestResult(speedKbps = -1L, delayMillis = delayMillis)
        }

        // Each node gets its own CoreController — completely isolated from the running VPN service.
        val controller = CoreNativeManager.newCoreController(NoopCoreCallback())

        return try {
            controller.startLoop(configResult.content, 0 /* tunFd=0, proxy-only */)

            if (!controller.isRunning) {
                LogUtil.w(AppConfig.TAG, "SpeedTestWorker: core failed to start for $guid")
                return SpeedTestResult(speedKbps = -1L, delayMillis = delayMillis)
            }

            // Give the core a moment to bind the SOCKS port before connecting.
            Thread.sleep(600L)

            measureDownloadSpeed(localPort).copy(delayMillis = delayMillis)
        } catch (e: Exception) {
            LogUtil.e(AppConfig.TAG, "SpeedTestWorker: error testing $guid", e)
            SpeedTestResult(speedKbps = -1L, delayMillis = delayMillis)
        } finally {
            try {
                controller.stopLoop()
            } catch (_: Exception) {
                // ignore — best-effort cleanup
            }
        }
    }

    private fun measureRealDelay(guid: String): Long {
        val configResult = CoreConfigManager.getV2rayConfig4Speedtest(context, guid)
        if (!configResult.status) {
            LogUtil.w(AppConfig.TAG, "SpeedTestWorker: delay config build failed for $guid: ${configResult.errorMessage}")
            return -1L
        }
        val delay = CoreNativeManager.measureOutboundDelay(configResult.content, SettingsManager.getDelayTestUrl())
        return if (delay >= 0) {
            delay
        } else {
            CoreNativeManager.measureOutboundDelay(configResult.content, SettingsManager.getDelayTestUrl(true))
        }
    }

    /**
     * Download from [SettingsManager.getSpeedTestUrl] through a local SOCKS5 proxy on [socksPort]
     * for up to [SettingsManager.getSpeedTestDurationSec] seconds.
     *
     * @return Speed in Kbps = (totalBytes × 8) / elapsedMs, or -1 on failure.
     */
    private fun measureDownloadSpeed(socksPort: Int): SpeedTestResult {
        val url = SettingsManager.getSpeedTestUrl()
        val durationMs = SettingsManager.getSpeedTestDurationSec() * 1000L
        val timeoutMs = SettingsManager.getSpeedTestTimeoutSec() * 1000L

        val proxy = Proxy(Proxy.Type.SOCKS, InetSocketAddress(AppConfig.LOOPBACK, socksPort))
        val client = OkHttpClient.Builder()
            .proxy(proxy)
            .connectTimeout(timeoutMs, TimeUnit.MILLISECONDS)
            .readTimeout(timeoutMs, TimeUnit.MILLISECONDS)
            .build()

        val request = Request.Builder()
            .url(url)
            .addHeader("Cache-Control", "no-cache")
            .build()

        var totalBytes = 0L
        val startTime = System.currentTimeMillis()
        val deadline = startTime + durationMs
        val buf = Buffer()

        return try {
            client.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    LogUtil.w(AppConfig.TAG, "SpeedTestWorker: HTTP ${response.code} from $url")
                    return SpeedTestResult.failure()
                }
                val source = response.body?.source() ?: return SpeedTestResult.failure()

                // Stream-read in 64 KB chunks until the measurement window expires.
                while (System.currentTimeMillis() < deadline && !source.exhausted()) {
                    val bytesRead = source.read(buf, 65536L)
                    if (bytesRead <= 0L) break
                    totalBytes += bytesRead
                    buf.clear()
                }
            }

            val elapsedMs = System.currentTimeMillis() - startTime
            if (elapsedMs <= 0L || totalBytes <= 0L) return SpeedTestResult.failure()

            // Kbps = (bytes × 8) / elapsedMs  (ms → s cancels with 1000 for Kbps)
            SpeedTestResult(
                speedKbps = (totalBytes * 8L) / elapsedMs,
                delayMillis = -1L
            )
        } catch (e: Exception) {
            LogUtil.e(AppConfig.TAG, "SpeedTestWorker: download error", e)
            SpeedTestResult.failure()
        }
    }

    /**
     * Allocate an ephemeral OS port by binding to port 0 and immediately releasing it.
     * The tiny race between release and core bind is acceptable in practice.
     */
    private fun allocateFreePort(): Int? {
        return try {
            ServerSocket(0).use { it.localPort }
        } catch (e: Exception) {
            LogUtil.e(AppConfig.TAG, "SpeedTestWorker: failed to allocate free port", e)
            null
        }
    }

    /** A no-op CoreCallbackHandler used for standalone speed-test core instances. */
    private class NoopCoreCallback : CoreCallbackHandler {
        override fun startup(): Long = 0L
        override fun shutdown(): Long = 0L
        override fun onEmitStatus(l: Long, s: String?): Long = 0L
    }

    private data class SpeedTestResult(
        val speedKbps: Long,
        val delayMillis: Long
    ) {
        companion object {
            fun failure() = SpeedTestResult(-1L, -1L)
        }
    }
}
