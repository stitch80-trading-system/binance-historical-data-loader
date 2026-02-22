package com.stitch80.historicalloader.model

import java.time.Instant
import java.util.UUID

/**
 * Request to load historical kline data from Binance.
 */
data class LoadKlinesRequest(
    val symbol: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long? = null,
    val limit: Int? = null,
)

/**
 * Represents the current state of a data loading job.
 */
enum class JobStatus {
    PENDING,
    RUNNING,
    COMPLETED,
    FAILED,
}

/**
 * Tracks the progress and state of a historical data loading job.
 */
data class JobState(
    val id: String = UUID.randomUUID().toString(),
    val symbol: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long,
    val topic: String,
    val status: JobStatus = JobStatus.PENDING,
    val recordsLoaded: Long = 0,
    val totalApiCalls: Long = 0,
    val errorMessage: String? = null,
    val createdAt: Instant = Instant.now(),
    val startedAt: Instant? = null,
    val completedAt: Instant? = null,
)

/**
 * Response DTO for job-related API calls.
 */
data class JobResponse(
    val id: String,
    val symbol: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long,
    val topic: String,
    val status: JobStatus,
    val recordsLoaded: Long,
    val totalApiCalls: Long,
    val errorMessage: String?,
    val createdAt: String,
    val startedAt: String?,
    val completedAt: String?,
) {
    companion object {
        fun from(state: JobState): JobResponse = JobResponse(
            id = state.id,
            symbol = state.symbol,
            interval = state.interval,
            startTime = state.startTime,
            endTime = state.endTime,
            topic = state.topic,
            status = state.status,
            recordsLoaded = state.recordsLoaded,
            totalApiCalls = state.totalApiCalls,
            errorMessage = state.errorMessage,
            createdAt = state.createdAt.toString(),
            startedAt = state.startedAt?.toString(),
            completedAt = state.completedAt?.toString(),
        )
    }
}
