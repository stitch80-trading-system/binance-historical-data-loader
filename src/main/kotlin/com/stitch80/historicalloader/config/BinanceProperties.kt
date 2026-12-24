package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "binance")
data class BinanceProperties(
    val baseUrl: String,
    val klinesPath: String,
    val maxLimit: Int,
    val requestDelayMs: Long,
    val retry: RetryProperties = RetryProperties(),
    /** How far past its close time a candle must be before it counts as closed. */
    val closedCandleMarginMs: Long = 2_000,
) {
    init {
        require(closedCandleMarginMs >= 0) { "binance.closed-candle-margin-ms must not be negative, was $closedCandleMarginMs" }
    }
}
