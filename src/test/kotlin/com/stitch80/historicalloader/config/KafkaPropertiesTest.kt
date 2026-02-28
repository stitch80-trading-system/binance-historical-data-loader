package com.stitch80.historicalloader.config

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class KafkaPropertiesTest {

    private val kafkaProperties = KafkaProperties(
        bootstrapServers = "localhost:9092",
        schemaRegistryUrl = "http://localhost:8081",
        topicPrefix = "hist.binance.klines",
        producer = ProducerProperties(
            acks = "all",
            retries = 3,
            lingerMs = 5,
            batchSize = 16384,
            compressionType = "snappy",
        ),
        topic = TopicProperties(
            partitions = 1,
            replicationFactor = 1,
            retentionMs = -1,
            cleanupPolicy = "delete",
        ),
    )

    @Test
    fun `topicName generates correct topic for symbol and interval`() {
        assertEquals(
            "hist.binance.klines.btcusdt.5m",
            kafkaProperties.topicName("BTCUSDT", "5m"),
        )
    }

    @Test
    fun `topicName lowercases symbol`() {
        assertEquals(
            "hist.binance.klines.ethusdt.1h",
            kafkaProperties.topicName("ETHUSDT", "1h"),
        )
    }

    @Test
    fun `topicName handles already lowercase symbol`() {
        assertEquals(
            "hist.binance.klines.solusdt.15m",
            kafkaProperties.topicName("solusdt", "15m"),
        )
    }
}
