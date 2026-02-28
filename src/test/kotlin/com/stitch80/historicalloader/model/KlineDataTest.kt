package com.stitch80.historicalloader.model

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class KlineDataTest {

    @Test
    fun `fromBinanceArray parses valid kline array`() {
        // Binance API response format: array of mixed types
        val binanceArray: List<Any> = listOf(
            1704067200000L,    // openTime
            "42000.50",        // open
            "42500.00",        // high
            "41800.25",        // low
            "42200.75",        // close
            "150.123",         // baseVolume
            1704067499999L,    // closeTime
            "6300000.50",      // quoteVolume
            2500L,             // numberOfTrades
            "80.500",          // takerBuyBaseVolume
            "3380000.25",      // takerBuyQuoteVolume
            "0",               // ignore
        )

        val kline = KlineData.fromBinanceArray(binanceArray)

        assertEquals(1704067200000L, kline.openTime)
        assertEquals("42000.50", kline.open)
        assertEquals("42500.00", kline.high)
        assertEquals("41800.25", kline.low)
        assertEquals("42200.75", kline.close)
        assertEquals("150.123", kline.baseVolume)
        assertEquals(1704067499999L, kline.closeTime)
        assertEquals("6300000.50", kline.quoteVolume)
        assertEquals(2500L, kline.numberOfTrades)
        assertEquals("80.500", kline.takerBuyBaseVolume)
        assertEquals("3380000.25", kline.takerBuyQuoteVolume)
    }

    @Test
    fun `fromBinanceArray preserves string precision for prices`() {
        val binanceArray: List<Any> = listOf(
            1704067200000L,
            "0.00000001",      // very small price (satoshi-level)
            "0.00000002",
            "0.00000001",
            "0.00000001",
            "99999999.99999999",
            1704067499999L,
            "1.00000000",
            1L,
            "50000000.00000000",
            "0.50000000",
            "0",
        )

        val kline = KlineData.fromBinanceArray(binanceArray)

        // Prices should be preserved as-is — no floating-point rounding
        assertEquals("0.00000001", kline.open)
        assertEquals("99999999.99999999", kline.baseVolume)
    }
}
