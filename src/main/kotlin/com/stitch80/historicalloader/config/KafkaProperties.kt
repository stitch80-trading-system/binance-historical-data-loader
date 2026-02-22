package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "kafka")
data class KafkaProperties(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val topicPrefix: String,
    val producer: ProducerProperties,
    val topic: TopicProperties,
) {
    /**
     * Builds topic name following the convention: hist.binance.klines.<symbol>.<interval>
     * Example: hist.binance.klines.btcusdt.5m
     */
    fun topicName(symbol: String, interval: String): String =
        "$topicPrefix.${symbol.lowercase()}.$interval"
}

data class ProducerProperties(
    val acks: String,
    val retries: Int,
    val lingerMs: Int,
    val batchSize: Int,
    val compressionType: String,
)

data class TopicProperties(
    val partitions: Int,
    val replicationFactor: Short,
    val retentionMs: Long,
    val cleanupPolicy: String,
)
