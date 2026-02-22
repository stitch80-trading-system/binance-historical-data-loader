package com.stitch80.historicalloader.model

/**
 * Represents a single kline (candlestick) returned by Binance REST API.
 *
 * Binance returns klines as arrays of arrays:
 * [
 *   [openTime, open, high, low, close, volume, closeTime, quoteVolume,
 *    numberOfTrades, takerBuyBaseVolume, takerBuyQuoteVolume, ignore]
 * ]
 *
 * Prices are kept as Strings to preserve decimal precision (no floating-point rounding).
 */
data class KlineData(
    val openTime: Long,
    val open: String,
    val high: String,
    val low: String,
    val close: String,
    val baseVolume: String,
    val closeTime: Long,
    val quoteVolume: String,
    val numberOfTrades: Long,
    val takerBuyBaseVolume: String,
    val takerBuyQuoteVolume: String,
) {
    companion object {
        /**
         * Parses a single kline array from Binance API response.
         * Expected format: [openTime, open, high, low, close, volume, closeTime,
         *                    quoteVolume, trades, takerBuyBase, takerBuyQuote, ignore]
         */
        fun fromBinanceArray(arr: List<Any>): KlineData = KlineData(
            openTime = (arr[0] as Number).toLong(),
            open = arr[1].toString(),
            high = arr[2].toString(),
            low = arr[3].toString(),
            close = arr[4].toString(),
            baseVolume = arr[5].toString(),
            closeTime = (arr[6] as Number).toLong(),
            quoteVolume = arr[7].toString(),
            numberOfTrades = (arr[8] as Number).toLong(),
            takerBuyBaseVolume = arr[9].toString(),
            takerBuyQuoteVolume = arr[10].toString(),
        )
    }
}
