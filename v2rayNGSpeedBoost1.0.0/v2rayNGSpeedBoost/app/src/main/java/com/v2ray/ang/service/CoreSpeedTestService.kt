package com.v2ray.ang.service

import android.app.Service
import android.content.Intent
import android.os.IBinder
import com.v2ray.ang.AppConfig
import com.v2ray.ang.R
import com.v2ray.ang.core.CoreNativeManager
import com.v2ray.ang.dto.SpeedTestEvent
import com.v2ray.ang.dto.TestServiceMessage
import com.v2ray.ang.enums.NotificationChannelType
import com.v2ray.ang.extension.serializable
import com.v2ray.ang.handler.MmkvManager
import com.v2ray.ang.util.LogUtil
import com.v2ray.ang.util.MessageUtil
import com.v2ray.ang.util.NotificationHelper
import java.util.Collections

/**
 * Foreground service that orchestrates batch download-speed tests.
 *
 * Lifecycle mirrors [CoreTestService]:
 *  - [AppConfig.MSG_SPEED_TEST_START] → starts a new [SpeedTestWorkerService] batch
 *  - [AppConfig.MSG_SPEED_TEST_CANCEL] / stopService → cancels all active workers
 *
 * Runs in the ":RunSoLibV2RayDaemon" process (same as [CoreTestService]) so the
 * libv2ray native environment is already initialised when it is first accessed.
 */
class CoreSpeedTestService : Service() {

    // All active batch workers; synchronised list for thread safety.
    private val activeWorkers = Collections.synchronizedList(mutableListOf<SpeedTestWorkerService>())

    override fun onCreate() {
        super.onCreate()
        CoreNativeManager.initCoreEnv(this)
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onDestroy() {
        LogUtil.i(AppConfig.TAG, "CoreSpeedTestService destroying, cancelling ${activeWorkers.size} active workers")
        val snapshot = ArrayList(activeWorkers)
        snapshot.forEach { it.cancel() }
        activeWorkers.clear()
        NotificationHelper.stopForeground(this)
        super.onDestroy()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val message = intent?.serializable<TestServiceMessage>("content")
        if (message == null) {
            stopSelf(startId)
            return START_NOT_STICKY
        }

        when (message.key) {
            AppConfig.MSG_SPEED_TEST_START -> handleStart(message, startId)
            AppConfig.MSG_SPEED_TEST_CANCEL -> handleCancel()
            else -> {
                NotificationHelper.stopForeground(this)
                stopSelf(startId)
            }
        }
        return START_NOT_STICKY
    }

    // ─── Private helpers ─────────────────────────────────────────────────────

    private fun handleStart(message: TestServiceMessage, startId: Int) {
        LogUtil.i(AppConfig.TAG, "CoreSpeedTestService starting worker, subscription=${message.subscriptionId}")

        NotificationHelper.startForeground(
            this,
            NotificationChannelType.CORE_TEST,
            getString(R.string.app_name),
            getString(R.string.title_speed_test_all_server)
        )

        val guids = when {
            message.serverGuids.isNotEmpty() -> message.serverGuids
            message.subscriptionId.isNotEmpty() -> MmkvManager.decodeServerList(message.subscriptionId)
            else -> MmkvManager.decodeAllServerList()
        }

        if (guids.isEmpty()) {
            NotificationHelper.stopForeground(this)
            stopSelf(startId)
            return
        }

        lateinit var worker: SpeedTestWorkerService
        worker = SpeedTestWorkerService(
            context = this,
            guids = guids,
            onEvent = { event ->
                handleWorkerEvent(event) { activeWorkers.remove(worker) }
            }
        )
        activeWorkers.add(worker)
        worker.start()
    }

    private fun handleWorkerEvent(event: SpeedTestEvent, onWorkerDone: () -> Unit) {
        when (event) {
            is SpeedTestEvent.Progress -> {
                NotificationHelper.updateNotification(
                    channelType = NotificationChannelType.CORE_TEST,
                    context = this,
                    content = getString(R.string.connection_runing_task_left, event.text)
                )
                MessageUtil.sendMsg2UI(this, AppConfig.MSG_SPEED_TEST_NOTIFY, event.text)
            }

            is SpeedTestEvent.Result -> {
                MmkvManager.encodeServerTestDelayMillis(event.guid, event.delayMillis)
                MmkvManager.encodeServerDownloadSpeed(event.guid, event.speedKbps)
                MessageUtil.sendMsg2UI(this, AppConfig.MSG_SPEED_TEST_SUCCESS, event.guid)
            }

            is SpeedTestEvent.Finish -> {
                MessageUtil.sendMsg2UI(this, AppConfig.MSG_SPEED_TEST_FINISH, event.status)
                onWorkerDone()
                if (activeWorkers.isEmpty()) {
                    NotificationHelper.stopForeground(this)
                    stopSelf()
                }
            }
        }
    }

    private fun handleCancel() {
        LogUtil.i(AppConfig.TAG, "CoreSpeedTestService received cancel, stopping ${activeWorkers.size} workers")
        val snapshot = ArrayList(activeWorkers)
        snapshot.forEach { it.cancel() }
        activeWorkers.clear()
        NotificationHelper.stopForeground(this)
        stopSelf()
    }
}
