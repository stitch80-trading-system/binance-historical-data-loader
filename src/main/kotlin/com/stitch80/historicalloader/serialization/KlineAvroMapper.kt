package com.stitch80.historicalloader.serialization

import com.stitch80.historicalloader.model.KlineData
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.springframework.stereotype.Component

/**
 * Maps KlineData domain objects to Avro GenericRecords for Kafka serialization.
 *
 * Uses GenericRecord (not generated SpecificRecord) to keep the build simple —
 * same approach as the sibling binance-kafka-producer project.
 * Schema is loaded from classpath once at startup.
 */
@Component
class KlineAvroMapper {

    val schema: Schema = Schema.Parser().parse(
        this::class.java.getResourceAsStream("/avro/HistoricalKlineEvent.avsc")
            ?: throw IllegalStateException("HistoricalKlineEvent.avsc not found on classpath")
    )

    fun toGenericRecord(
        kline: KlineData,
        symbol: String,
        interval: String,
        ingestionTime: Long,
    ): GenericRecord = GenericData.Record(schema).apply {
        put("symbol", symbol.uppercase())
        put("interval", interval)
        put("openTime", kline.openTime)
        put("closeTime", kline.closeTime)
        put("open", kline.open)
        put("high", kline.high)
        put("low", kline.low)
        put("close", kline.close)
        put("baseVolume", kline.baseVolume)
        put("quoteVolume", kline.quoteVolume)
        put("numberOfTrades", kline.numberOfTrades)
        put("takerBuyBaseVolume", kline.takerBuyBaseVolume)
        put("takerBuyQuoteVolume", kline.takerBuyQuoteVolume)
        put("ingestionTime", ingestionTime)
        put("dataSource", "venue")
    }
}
