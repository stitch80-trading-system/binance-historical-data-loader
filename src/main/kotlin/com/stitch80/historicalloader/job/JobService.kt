package com.stitch80.historicalloader.job

import com.stitch80.historicalloader.binance.BinanceKlineClient
import com.stitch80.historicalloader.config.JobProperties
import com.stitch80.historicalloader.config.KafkaProperties
import com.stitch80.historicalloader.kafka.KafkaTopicManager
import com.stitch80.historicalloader.kafka.KlineKafkaProducer
import com.stitch80.historicalloader.model.JobState
import com.stitch80.historicalloader.model.JobStatus
import com.stitch80.historicalloader.model.LoadKlinesRequest
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.onEach
import mu.KotlinLogging
import org.apache.kafka.common.header.internals.RecordHeaders
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Orchestrates the historical kline data loading process.
 *
 * Responsibilities:
 *   1. Validate incoming requests
 *   2. Create and track job state
 *   3. Launch background coroutine for the loading pipeline:
 *      - Prepare Kafka topic (create or clear)
 *      - Paginate through Binance API
 *      - Produce Avro records to Kafka
 *   4. Expose job status for polling
 *
 * Uses a SupervisorJob so individual job failures don't cancel other running jobs.
 */
@Service
class JobService(
    private val binanceClient: BinanceKlineClient,
    private val topicManager: KafkaTopicManager,
    private val kafkaProducer: KlineKafkaProducer,
    private val kafkaProperties: KafkaProperties,
    private val jobProperties: JobProperties,
    meterRegistry: MeterRegistry,
) {

    private val jobs = ConcurrentHashMap<String, JobState>()

    // Coroutine scope for background job execution
    // SupervisorJob ensures one failing job doesn't cancel others
    private val supervisorJob = SupervisorJob()
    private val jobScope = CoroutineScope(Dispatchers.IO + supervisorJob)

    private val jobDurationTimer: Timer = Timer.builder("historical_loader.job.duration")
        .description("Duration of historical data loading jobs")
        .register(meterRegistry)

    /**
     * Submits a new kline loading job.
     * Validates the request, creates a job, and launches the loading pipeline in the background.
     *
     * @return The initial job state
     * @throws IllegalArgumentException if the request is invalid
     */
    fun submitJob(request: LoadKlinesRequest): JobState {
        val resolvedEndTime = request.endTime ?: System.currentTimeMillis()
        validateRequest(request, resolvedEndTime)

        val topicName = kafkaProperties.topicName(request.symbol, request.interval)

        val job = JobState(
            symbol = request.symbol.uppercase(),
            interval = request.interval,
            startTime = request.startTime,
            endTime = resolvedEndTime,
            topic = topicName,
        )

        jobs[job.id] = job
        logger.info { "Job ${job.id} created — ${job.symbol}/${job.interval} -> $topicName" }

        // Launch the loading pipeline in the background
        jobScope.launch {
            executeJob(job.id, request)
        }

        return job
    }

    /**
     * Retrieves the current state of a job.
     */
    fun getJob(jobId: String): JobState? = jobs[jobId]

    /**
     * Returns all job states (for listing endpoint).
     */
    fun getAllJobs(): List<JobState> = jobs.values.toList()
        .sortedByDescending { it.createdAt }

    /**
     * Executes the full data loading pipeline for a job.
     */
    private suspend fun executeJob(jobId: String, request: LoadKlinesRequest) {
        updateJob(jobId) { copy(status = JobStatus.RUNNING, startedAt = Instant.now()) }
        logger.info { "Job $jobId starting execution" }

        val sample = Timer.start()

        // Declared outside the try so the catch block can report how many calls were
        // made and how many records were published before the failure.
        var apiCalls = 0L
        var recordCount = 0L

        try {
            val job = jobs[jobId]
                ?: throw IllegalStateException("Job $jobId not found in registry")
            val topicName = job.topic

            // Step 1: Prepare the Kafka topic (create if missing, clear if exists)
            logger.info { "Job $jobId — preparing topic '$topicName'" }
            topicManager.prepareTopicForIngestion(topicName)

            // Step 2: Fetch klines from Binance and produce to Kafka
            var firstRecord = true

            binanceClient.fetchKlines(
                symbol = request.symbol,
                interval = request.interval,
                startTime = request.startTime,
                endTime = job.endTime,
                limit = request.limit,
                onApiCall = { apiCalls = it },
            ).onEach { kline ->
                // Tag ALL records with X-Warmup header so the backtest processor
                // can identify historical data. The first record additionally gets
                // X-Warmup-Reset to trigger state reset for this symbol:interval.
                val headers = RecordHeaders().apply {
                    add(WARMUP_HEADER, "true".toByteArray())
                    if (firstRecord) {
                        firstRecord = false
                        add(RESET_STATE_HEADER, "true".toByteArray())
                    }
                }

                kafkaProducer.send(topicName, kline, request.symbol, request.interval, headers)
                recordCount++

                // Update progress periodically
                if (recordCount % jobProperties.progressLogInterval == 0L) {
                    updateJob(jobId) { copy(recordsLoaded = recordCount, totalApiCalls = apiCalls) }
                    logger.info { "Job $jobId — progress: $recordCount records loaded" }
                }
            }.collect()

            // Step 3: Flush remaining records
            kafkaProducer.flush()

            // Mark job as completed
            updateJob(jobId) {
                copy(
                    status = JobStatus.COMPLETED,
                    recordsLoaded = recordCount,
                    totalApiCalls = apiCalls,
                    completedAt = Instant.now(),
                )
            }

            sample.stop(jobDurationTimer)
            logger.info { "Job $jobId completed — $recordCount records loaded to '$topicName'" }

        } catch (e: Exception) {
            logger.error(e) { "Job $jobId failed" }
            updateJob(jobId) {
                copy(
                    status = JobStatus.FAILED,
                    errorMessage = "${e::class.simpleName}: ${e.message}",
                    // Recorded on failure too: how far a job got before dying is the first
                    // thing you want when diagnosing a rate limit or a truncated backfill.
                    recordsLoaded = recordCount,
                    totalApiCalls = apiCalls,
                    completedAt = Instant.now(),
                )
            }
            sample.stop(jobDurationTimer)
        }
    }

    /**
     * Thread-safe job state update using ConcurrentHashMap.compute().
     */
    private fun updateJob(jobId: String, update: JobState.() -> JobState) {
        jobs.compute(jobId) { _, existing ->
            existing?.update() ?: throw IllegalStateException("Job $jobId not found")
        }
    }

    /**
     * Graceful shutdown: cancel running jobs and wait for them to finish
     * before Spring destroys the KafkaProducer bean.
     */
    @PreDestroy
    fun shutdown() {
        logger.info { "Shutting down — cancelling running jobs and waiting for completion..." }
        jobScope.cancel()
        runBlocking {
            supervisorJob.children.forEach { it.join() }
        }
        logger.info { "All jobs stopped" }
    }

    companion object {
        private val logger = KotlinLogging.logger {}

        /** Kafka header present on ALL historical load candles — lets the processor identify warmup data. */
        private const val WARMUP_HEADER = "X-Warmup"

        /** Kafka header on the FIRST candle per job — triggers state reset in the backtest processor. */
        private const val RESET_STATE_HEADER = "X-Warmup-Reset"

        /**
         * Timestamps below this threshold are likely seconds instead of milliseconds.
         * 10_000_000_000 ms = Nov 20, 2286 — any real ms timestamp before ~2286 is above
         * any realistic epoch-seconds value, so this cleanly separates the two.
         */
        private const val MIN_TIMESTAMP_MS = 10_000_000_000L
    }

    private fun validateRequest(request: LoadKlinesRequest, resolvedEndTime: Long) {
        require(request.symbol.isNotBlank()) { "Symbol must not be blank" }
        require(request.interval in BinanceKlineClient.VALID_INTERVALS) {
            "Invalid interval '${request.interval}'. Valid intervals: ${BinanceKlineClient.VALID_INTERVALS}"
        }
        require(request.startTime > 0) { "startTime must be a positive epoch timestamp in milliseconds" }
        require(request.startTime >= MIN_TIMESTAMP_MS) {
            "startTime appears to be in seconds (${request.startTime}). " +
                    "Expected milliseconds — did you mean ${request.startTime * 1000}?"
        }
        request.endTime?.let { endTime ->
            require(endTime >= MIN_TIMESTAMP_MS) {
                "endTime appears to be in seconds ($endTime). " +
                        "Expected milliseconds — did you mean ${endTime * 1000}?"
            }
        }
        require(resolvedEndTime > request.startTime) { "endTime must be after startTime" }
        request.limit?.let { limit ->
            require(limit in 1..1000) { "limit must be between 1 and 1000" }
        }
    }
}
