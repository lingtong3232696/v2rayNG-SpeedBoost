package com.v2ray.ang.dto

sealed class SpeedTestEvent {

    /** Periodic progress update while the batch is still running. */
    data class Progress(val text: String) : SpeedTestEvent()

    /**
     * A single server result is available.
     * [speedKbps] is the measured download speed in Kbps, or -1 on failure.
     * [delayMillis] is the time to receive a successful response in ms, or -1 on failure.
     */
    data class Result(val guid: String, val speedKbps: Long, val delayMillis: Long) : SpeedTestEvent()

    /** The entire batch has finished (status "0") or been cancelled (status "-1"). */
    data class Finish(val status: String) : SpeedTestEvent()
}
