package com.stitch80.historicalloader.serialization

import com.stitch80.historicalloader.model.KlineData
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KlineAvroMapperTest {

    private val mapper = KlineAvroMapper()

    @Test
    fun `schema loads from classpath`() {
        assertNotNull(mapper.schema)
        assertEquals("HistoricalKlineEvent", mapper.schema.name)
        assertEquals("com.stitch80.historicalloader.avro", mapper.schema.namespace)
    }

    @Test
    fun `toGenericRecord maps all fields correctly`() {
        val kline = KlineData(
            openTime = 1704067200000L,
            open = "42000.50",
            high = "42500.00",
            low = "41800.25",
            close = "42200.75",
            baseVolume = "150.123",
            closeTime = 1704067499999L,
            quoteVolume = "6300000.50",
            numberOfTrades = 2500L,
            takerBuyBaseVolume = "80.500",
            takerBuyQuoteVolume = "3380000.25",
        )

        val ingestionTime = System.currentTimeMillis()
        val record = mapper.toGenericRecord(kline, "btcusdt", "5m", ingestionTime)

        assertEquals("BTCUSDT", record.get("symbol").toString())
        assertEquals("5m", record.get("interval").toString())
        assertEquals(1704067200000L, record.get("openTime"))
        assertEquals(1704067499999L, record.get("closeTime"))
        assertEquals("42000.50", record.get("open").toString())
        assertEquals("42500.00", record.get("high").toString())
        assertEquals("41800.25", record.get("low").toString())
        assertEquals("42200.75", record.get("close").toString())
        assertEquals("150.123", record.get("baseVolume").toString())
        assertEquals("6300000.50", record.get("quoteVolume").toString())
        assertEquals(2500L, record.get("numberOfTrades"))
        assertEquals("80.500", record.get("takerBuyBaseVolume").toString())
        assertEquals("3380000.25", record.get("takerBuyQuoteVolume").toString())
        assertEquals(ingestionTime, record.get("ingestionTime"))
        assertEquals("venue", record.get("dataSource").toString())
    }

    @Test
    fun `toGenericRecord always sets dataSource to venue`() {
        val kline = KlineData(
            openTime = 1704067200000L,
            open = "1.00",
            high = "1.00",
            low = "1.00",
            close = "1.00",
            baseVolume = "1.00",
            closeTime = 1704067499999L,
            quoteVolume = "1.00",
            numberOfTrades = 1L,
            takerBuyBaseVolume = "1.00",
            takerBuyQuoteVolume = "1.00",
        )

        val record = mapper.toGenericRecord(kline, "btcusdt", "1h", System.currentTimeMillis())

        assertEquals("venue", record.get("dataSource").toString())
    }

    @Test
    fun `toGenericRecord uppercases symbol`() {
        val kline = KlineData(
            openTime = 1704067200000L,
            open = "1.00",
            high = "1.00",
            low = "1.00",
            close = "1.00",
            baseVolume = "1.00",
            closeTime = 1704067499999L,
            quoteVolume = "1.00",
            numberOfTrades = 1L,
            takerBuyBaseVolume = "1.00",
            takerBuyQuoteVolume = "1.00",
        )

        val record = mapper.toGenericRecord(kline, "ethusdt", "1h", System.currentTimeMillis())

        assertEquals("ETHUSDT", record.get("symbol").toString())
    }
}
