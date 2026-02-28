package com.stitch80.historicalloader.model

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class JobModelsTest {

    @Test
    fun `JobState has correct defaults`() {
        val job = JobState(
            symbol = "BTCUSDT",
            interval = "5m",
            startTime = 1704067200000L,
            endTime = 1704153600000L,
            topic = "hist.binance.klines.btcusdt.5m",
        )

        assertNotNull(job.id)
        assertEquals(JobStatus.PENDING, job.status)
        assertEquals(0L, job.recordsLoaded)
        assertEquals(0L, job.totalApiCalls)
        assertNull(job.errorMessage)
        assertNotNull(job.createdAt)
        assertNull(job.startedAt)
        assertNull(job.completedAt)
    }

    @Test
    fun `JobResponse from creates correct DTO`() {
        val job = JobState(
            symbol = "ETHUSDT",
            interval = "1h",
            startTime = 1704067200000L,
            endTime = 1704153600000L,
            topic = "hist.binance.klines.ethusdt.1h",
            status = JobStatus.COMPLETED,
            recordsLoaded = 1500,
        )

        val response = JobResponse.from(job)

        assertEquals(job.id, response.id)
        assertEquals("ETHUSDT", response.symbol)
        assertEquals("1h", response.interval)
        assertEquals("hist.binance.klines.ethusdt.1h", response.topic)
        assertEquals(JobStatus.COMPLETED, response.status)
        assertEquals(1500L, response.recordsLoaded)
    }
}
