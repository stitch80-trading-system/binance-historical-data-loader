package com.stitch80.historicalloader.controller

import com.stitch80.historicalloader.job.JobService
import com.stitch80.historicalloader.model.JobResponse
import com.stitch80.historicalloader.model.LoadKlinesRequest
import mu.KotlinLogging
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * REST controller for managing historical kline data loading jobs.
 *
 * Endpoints:
 *   POST /api/v1/jobs/klines  — Submit a new loading job
 *   GET  /api/v1/jobs/{id}    — Get job status by ID
 *   GET  /api/v1/jobs         — List all jobs
 */
@RestController
@RequestMapping("/api/v1/jobs")
class KlineJobController(
    private val jobService: JobService,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    /**
     * Submit a new historical kline data loading job.
     *
     * The job runs asynchronously — returns 202 Accepted with the job state immediately.
     * Poll GET /api/v1/jobs/{id} for progress.
     *
     * Example request body:
     * {
     *   "symbol": "BTCUSDT",
     *   "interval": "5m",
     *   "start_time": 1704067200000,
     *   "end_time": 1704153600000,
     *   "limit": 1000
     * }
     */
    @PostMapping("/klines")
    fun submitKlineJob(@RequestBody request: LoadKlinesRequest): ResponseEntity<JobResponse> {
        logger.info { "Received kline loading request: $request" }

        val jobState = jobService.submitJob(request)
        return ResponseEntity
            .status(HttpStatus.ACCEPTED)
            .body(JobResponse.from(jobState))
    }

    /**
     * Get the current status of a job by its ID.
     */
    @GetMapping("/{id}")
    fun getJob(@PathVariable id: String): ResponseEntity<JobResponse> {
        val jobState = jobService.getJob(id)
            ?: return ResponseEntity.notFound().build()

        return ResponseEntity.ok(JobResponse.from(jobState))
    }

    /**
     * List all jobs (most recent first).
     */
    @GetMapping
    fun getAllJobs(): ResponseEntity<List<JobResponse>> {
        val jobs = jobService.getAllJobs().map { JobResponse.from(it) }
        return ResponseEntity.ok(jobs)
    }
}
