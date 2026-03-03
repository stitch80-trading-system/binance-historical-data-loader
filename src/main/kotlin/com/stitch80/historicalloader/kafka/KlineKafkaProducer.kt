package com.stitch80.historicalloader.kafka

import com.stitch80.historicalloader.model.KlineData
import com.stitch80.historicalloader.serialization.KlineAvroMapper
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.suspendCancellableCoroutine
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.Headers
import org.springframework.stereotype.Component
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Kafka producer for historical kline data with Avro serialization.
 *
 * Uses suspendCancellableCoroutine to convert the async Kafka send callback
 * into a coroutine-friendly suspend function. This allows the job service to
 * await each send — guaranteeing ordering in the topic.
 *
 * Key design decisions:
 *   - String key = openTime (ensures deterministic partitioning per candle)
 *   - Await each send to guarantee ordering (sequential produce)
 *   - Micrometer counters for sent/failed records
 */
@Component
class KlineKafkaProducer(
    private val kafkaProducer: KafkaProducer<String, GenericRecord>,
    private val klineAvroMapper: KlineAvroMapper,
    meterRegistry: MeterRegistry,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private val sentCounter: Counter = Counter.builder("historical_loader.kafka.records.sent")
        .description("Total Avro records successfully sent to Kafka")
        .register(meterRegistry)

    private val failedCounter: Counter = Counter.builder("historical_loader.kafka.records.failed")
        .description("Total Kafka send failures")
        .register(meterRegistry)

    /**
     * Sends a single kline record to the specified Kafka topic and awaits acknowledgement.
     *
     * Suspends until the broker acknowledges the write (or an error occurs).
     * This guarantees chronological ordering when called sequentially.
     *
     * @param headers optional Kafka headers to attach (e.g. warmup reset marker for backtest state reset)
     */
    suspend fun send(
        topic: String,
        kline: KlineData,
        symbol: String,
        interval: String,
        headers: Headers? = null,
    ) {
        val ingestionTime = System.currentTimeMillis()
        val avroRecord = klineAvroMapper.toGenericRecord(kline, symbol, interval, ingestionTime)

        // Use openTime as the key — deterministic partitioning per candle
        val producerRecord = if (headers != null) {
            ProducerRecord(topic, null, null, kline.openTime.toString(), avroRecord, headers)
        } else {
            ProducerRecord(topic, kline.openTime.toString(), avroRecord)
        }

        suspendCancellableCoroutine { continuation ->
            kafkaProducer.send(producerRecord) { metadata, exception ->
                if (exception != null) {
                    failedCounter.increment()
                    logger.error(exception) { "Failed to send kline to $topic (openTime=${kline.openTime})" }
                    continuation.resumeWithException(exception)
                } else {
                    sentCounter.increment()
                    logger.trace {
                        "Sent kline to ${metadata.topic()} " +
                            "partition=${metadata.partition()} offset=${metadata.offset()}"
                    }
                    continuation.resume(Unit)
                }
            }
        }
    }

    /**
     * Flushes any buffered records to the broker.
     * Should be called after all records for a job have been sent.
     */
    fun flush() {
        kafkaProducer.flush()
    }
}
