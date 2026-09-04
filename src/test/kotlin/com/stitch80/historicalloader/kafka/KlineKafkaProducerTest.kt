package com.stitch80.historicalloader.kafka

import com.stitch80.historicalloader.model.KlineData
import com.stitch80.historicalloader.serialization.KlineAvroMapper
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * The hist.* topics are consumed by the same IndicatorProcessor as the realtime raw.*
 * topics, whose HTF veto requires all records of a symbol to land on the same partition
 * NUMBER across topics. The realtime producers key by uppercase symbol; the historical
 * loader must key identically — keying by openTime would scatter a symbol's candles
 * across partitions as soon as a hist topic gets more than one partition, fragmenting
 * indicator state across tasks.
 */
class KlineKafkaProducerTest {

    private val mockProducer = MockProducer(
        true,
        StringSerializer(),
        Serializer<GenericRecord> { _, _ -> ByteArray(0) },
    )
    private val producer = KlineKafkaProducer(mockProducer, KlineAvroMapper(), SimpleMeterRegistry())

    private val kline = KlineData(
        openTime = 1_750_000_000_000L,
        open = "100.0",
        high = "101.0",
        low = "99.0",
        close = "100.5",
        baseVolume = "10",
        closeTime = 1_750_003_599_999L,
        quoteVolume = "1000",
        numberOfTrades = 42,
        takerBuyBaseVolume = "5",
        takerBuyQuoteVolume = "500",
    )

    @Test
    fun `records are keyed by uppercase symbol for co-partitioning with realtime topics`() {
        runBlocking {
            producer.send("hist.binance.klines.btcusdt.1h", kline, "btcusdt", "1h")
        }

        assertThat(mockProducer.history()).hasSize(1)
        assertThat(mockProducer.history().first().key()).isEqualTo("BTCUSDT")
    }

    @Test
    fun `records with headers keep the symbol key and the headers`() {
        val headers = RecordHeaders().add("X-Warmup", byteArrayOf(1))

        runBlocking {
            producer.send("hist.binance.klines.btcusdt.1h", kline, "btcusdt", "1h", headers)
        }

        val sent = mockProducer.history().first()
        assertThat(sent.key()).isEqualTo("BTCUSDT")
        assertThat(sent.headers().lastHeader("X-Warmup")).isNotNull
    }
}
