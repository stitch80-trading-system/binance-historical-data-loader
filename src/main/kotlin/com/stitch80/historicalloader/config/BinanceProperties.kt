package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "binance")
data class BinanceProperties(
    val baseUrl: String,
    val klinesPath: String,
    val maxLimit: Int,
    val requestDelayMs: Long,
)
