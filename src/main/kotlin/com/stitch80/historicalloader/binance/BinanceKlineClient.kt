package com.stitch80.historicalloader.binance

import com.stitch80.historicalloader.config.BinanceProperties
import com.stitch80.historicalloader.model.KlineData
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import org.springframework.stereotype.Component
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.reactive.function.client.bodyToMono
import java.time.Clock

/**
 * Binance REST API client for fetching historical kline (candlestick) data.
 *
 * Handles pagination automatically: Binance returns a maximum of 1000 records per request,
 * so large date ranges are fetched via sequential paginated calls.
 *
 * Sequential pagination is chosen over parallel for two reasons:
 *   1. Preserves chronological ordering for Kafka — no need to sort/reorder
 *   2. Respects Binance rate limits (USDT-M futures: 5 weight per limit=1000
 *      call, 2400 weight/minute — see request-delay-ms in application.yml)
 *
 * Only closed candles are emitted. The exchange also returns the candle that is still forming,
 * which the processing core would treat as final.
 *
 * Returns a Kotlin Flow that emits KlineData records in chronological order.
 */
@Component
class BinanceKlineClient(
    private val webClient: WebClient,
    private val binanceProperties: BinanceProperties,
    private val clock: Clock = Clock.systemUTC(),
) {

    companion object {
        private val logger = KotlinLogging.logger {}

        /** Supported kline intervals per Binance API docs */
        val VALID_INTERVALS = setOf(
            "1s", "1m", "3m", "5m", "15m", "30m",
            "1h", "2h", "4h", "6h", "8h", "12h",
            "1d", "3d", "1w", "1M",
        )
    }

    /**
     * Fetches historical kline data as a Flow, paginating through the Binance API.
     *
     * Each emission is a single KlineData record in chronological order.
     * The flow completes when all data for the given time range has been fetched. A candle is
     * emitted only if it closed before the fetch started.
     *
     * @param symbol  Trading pair (e.g. "BTCUSDT")
     * @param interval  Kline interval (e.g. "5m")
     * @param startTime  Start of time range (epoch ms, inclusive)
     * @param endTime  End of time range (epoch ms, inclusive)
     * @param limit  Records per API call (max 1000, default from config)
     * @return Flow of KlineData records, chronologically ordered
     */
    fun fetchKlines(
        symbol: String,
        interval: String,
        startTime: Long,
        endTime: Long,
        limit: Int? = null,
        onApiCall: (Long) -> Unit = {},
    ): Flow<KlineData> = flow {
        val effectiveLimit = (limit ?: binanceProperties.maxLimit).coerceAtMost(binanceProperties.maxLimit)
        var cursor = startTime
        var apiCallCount = 0L
        // Read once, before any request: a candle that closed by now is complete in every later
        // response, and one cutoff for all pages cannot leave a gap between them. The margin
        // covers a host clock running ahead of the exchange's.
        val closedBefore = clock.millis() - binanceProperties.closedCandleMarginMs

        logger.info {
            "Starting kline fetch — symbol=$symbol, interval=$interval, " +
                "startTime=$startTime, endTime=$endTime, limit=$effectiveLimit"
        }

        while (cursor < endTime) {
            val batch = fetchBatch(symbol, interval, cursor, endTime, effectiveLimit)
            apiCallCount++
            onApiCall(apiCallCount)

            if (batch.isEmpty()) {
                logger.info { "Empty batch received at cursor=$cursor — no more data available" }
                break
            }

            logger.debug {
                "Batch $apiCallCount: fetched ${batch.size} klines " +
                    "(${batch.first().openTime} -> ${batch.last().closeTime})"
            }

            for (kline in batch) {
                if (kline.closeTime >= closedBefore) continue
                emit(kline)
            }

            // Move cursor past the last kline's close time to avoid duplicates
            cursor = batch.last().closeTime + 1

            // If we got fewer records than requested, we've reached the end
            if (batch.size < effectiveLimit) {
                logger.info { "Received partial batch (${batch.size} < $effectiveLimit) — data complete" }
                break
            }

            // Delay between calls to respect Binance rate limits
            delay(binanceProperties.requestDelayMs)
        }

        logger.info { "Kline fetch complete — $apiCallCount API call(s) made for $symbol/$interval" }
    }

    /**
     * Fetches a single batch of klines from the Binance API, retrying transient failures
     * (see [withRetry]).
     */
    private suspend fun fetchBatch(
        symbol: String,
        interval: String,
        startTime: Long,
        endTime: Long,
        limit: Int,
    ): List<KlineData> {
        val response = withRetry(binanceProperties.retry, binanceProperties.requestDelayMs, clock) {
            webClient.get()
                .uri { uriBuilder ->
                    uriBuilder
                        .path(binanceProperties.klinesPath)
                        .queryParam("symbol", symbol.uppercase())
                        .queryParam("interval", interval)
                        .queryParam("startTime", startTime)
                        .queryParam("endTime", endTime)
                        .queryParam("limit", limit)
                        .build()
                }
                .retrieve()
                .bodyToMono<List<List<Any>>>()
        }

        return response.map { KlineData.fromBinanceArray(it) }
    }
}
