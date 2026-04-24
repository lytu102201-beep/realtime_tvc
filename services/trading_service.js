const { sequelize } = require('../config/database/db_config');
const { getRedisClient } = require('../config/redis/redis_config');
const { DataTypes, QueryTypes } = require('sequelize');
const logger = require('../utils/logger');
const moment = require('moment-timezone');

// Hàm lấy danh sách tài sản (assets)
async function getAssetsList() {
    const query = `
    SELECT
      a.provider + ':' + REPLACE(a.symbol, '&', 'AND') + ':' + CAST(a.asset_id AS NVARCHAR(10)) + ':' + CAST(p.provider_id AS NVARCHAR(10)) + ':' + a.currency AS symbol
    FROM TradingDB.dbo.assets a
    LEFT JOIN TradingDB.dbo.providers p ON a.provider = p.provider_code AND p.platforms = 'TVC'
    WHERE a.isActive = 1 AND a.symbol IS NOT NULL AND p.provider_id IS NOT NULL
    ORDER BY a.type, a.symbol;
  `;

    try {
        const rows = await sequelize.query(query, { type: QueryTypes.SELECT });
        const assets = rows.map(row => row.symbol).filter(symbol => symbol);
        logger.info(`Fetched ${assets.length} active assets`);
        if (!assets.length) {
            logger.warning('No valid assets found in database');
        }
        return assets.map(asset => [asset]);
    } catch (error) {
        logger.error(`Lỗi khi lấy danh sách assets: ${error}`);
        return [];
    }
}

// Hàm lấy danh sách timeframe
async function getTimeframeList() {
    const query = `
    SELECT
      t.timeframe_type,
      t.timeframe_call,
      t.seconds
    FROM
      TradingDB.dbo.timeframe t
    WHERE
      t.isActive = 1
    ORDER BY
      t.timeframe_id ASC;
  `;

    try {
        const rows = await sequelize.query(query, { type: QueryTypes.SELECT });
        const timeframes = rows.map(row => [row.timeframe_type, row.timeframe_call, row.seconds]);
        logger.info(`Fetched ${timeframes.length} active timeframes`);
        return timeframes;
    } catch (error) {
        logger.error(`Lỗi khi lấy danh sách timeframe: ${error}`);
        return [];
    }
}

// Hàm lưu hoặc cập nhật nến vào cơ sở dữ liệu
async function handleOlvcReplaceCloseCandleToDbSession(candleDf, symbol, timeframe) {
    // Skip if symbol is unknown or invalid
    if (!symbol || symbol === 'Unknown' || symbol.includes('Unknown')) {
        logger.warn(`Skipping DB storage for unknown symbol: ${symbol}`);
        return false;
    }
    // Skip if timeframe is invalid
    if (!timeframe || isNaN(parseInt(timeframe))) {
        logger.warn(`Skipping DB storage for invalid timeframe: ${timeframe}`);
        return false;
    }
    // Kiểm tra candleDf có rỗng không
    if (!candleDf || !Array.isArray(candleDf) || candleDf.length === 0) {
        logger.warning('Empty candle data provided');
        return false;
    }

    // Kiểm tra các cột bắt buộc
    const requiredColumns = ['date_time', 'open', 'high', 'low', 'close', 'volume'];
    const missingCols = requiredColumns.filter(col => !candleDf[0].hasOwnProperty(col));
    if (missingCols.length) {
        logger.error(`Missing required columns: ${missingCols.join(', ')}`);
        return false;
    }

    // Debug mẫu date_time
    logger.debug(`Sample date_time (first 5): ${candleDf.slice(0, 5).map(c => c.date_time)}`);

    // Chuyển đổi date_time sang định dạng Date và tìm bản ghi mới nhất
    let latestRecord;
    try {


        const candlesWithDate = candleDf.map(candle => {
            return {
                ...candle,
                date_time: moment.utc(candle.date_time).toISOString(),   // "2025-10-14T18:50:00.000Z"
            };
        })

        if (!candlesWithDate.length) {
            logger.warning('No valid date_time after conversion');
            return false;
        }

        // Tìm bản ghi mới nhất dựa trên date_time
        latestRecord = candlesWithDate.reduce((latest, current) =>
            current.date_time > latest.date_time ? current : latest
        );
    } catch (error) {
        logger.error(`Error converting date_time for ${symbol}: ${error}`);
        return false;
    }

    // Validate và chuẩn bị dữ liệu cho stored procedure
    try {
        // 1. Kiểm tra connection database
        await sequelize.authenticate();
        logger.debug('Database connection is alive');

        const recordData = {
            p_symbol: String(symbol).toUpperCase(),
            p_timeframe_call: parseInt(timeframe),
            p_date_time: latestRecord.date_time,
            p_open: parseFloat(latestRecord.open),
            p_high: parseFloat(latestRecord.high),
            p_low: parseFloat(latestRecord.low),
            p_close: parseFloat(latestRecord.close),
            p_volume: parseFloat(latestRecord.volume),
        };

        // Basic candle validation
        if (
            !(
                recordData.p_high >= recordData.p_low &&
                recordData.p_high >= recordData.p_open &&
                recordData.p_high >= recordData.p_close &&
                recordData.p_low <= recordData.p_open &&
                recordData.p_low <= recordData.p_close
            )
        ) {
            logger.warning(`Invalid candle logic for ${symbol} at ${recordData.p_date_time}`);
            return false;
        }

        logger.info(
            `Processing LATEST record for ${symbol} (timeframe: ${timeframe}): ` +
            `${recordData.p_date_time}, volume: ${recordData.p_volume.toFixed(8)}`
        );

        // 2. Sử dụng transaction để đảm bảo atomic
        const transaction = await sequelize.transaction();
        try {
            // Gọi stored procedure
            const startTime = Date.now();
            const result = await sequelize.query(
                `
          EXEC TradingDB.dbo.insert_replace_closed_candle
            :p_symbol, :p_timeframe_call, :p_date_time,
            :p_open, :p_high, :p_low, :p_close, :p_volume
          `,
                {
                    replacements: recordData,
                    type: QueryTypes.RAW,
                    transaction,
                }
            );

            // Sequelize trả về mảng [results, metadata]
            const resultData = result[0][0]; // Lấy bản ghi đầu tiên từ kết quả
            const dbTime = (Date.now() - startTime) / 1000;

            if (resultData && resultData.status === 'SUCCESS') {
                await transaction.commit();
                logger.info(
                    `✅ SUCCESS: ${symbol} (timeframe: ${timeframe}) - ` +
                    `inserted: ${resultData.inserted_rows}, ` +
                    `deleted: ${resultData.deleted_rows}, ` +
                    `volume: ${resultData.volume_used.toFixed(8)} in ${dbTime.toFixed(2)}s`
                );

                // Log nếu có nhiều bản ghi nhưng chỉ lưu 1
                if (candleDf.length > 1) {
                    logger.info(
                        `Note: ${candleDf.length - 1} older records were replaced ` +
                        `by latest: ${recordData.p_date_time}`
                    );
                }

                return true;
            } else {
                await transaction.rollback();
                logger.error(
                    `Procedure returned error for ${symbol}: ` +
                    `${resultData ? resultData.error_message || 'Unknown error' : 'No result'}`
                );
                return false;
            }
        } catch (innerError) {
            await transaction.rollback();
            throw innerError;
        }
    } catch (error) {
        logger.error(`Database or unexpected error for ${symbol}: ${error}`, error.stack);
        return false;
    }
}

async function handlePutCandleToRedis(candleDf, symbol, timeframe) {
    // Skip if symbol is unknown or invalid
    if (!symbol || symbol === 'Unknown' || symbol.includes('Unknown')) {
        logger.warn(`Skipping Redis storage for unknown symbol: ${symbol}`);
        return false;
    }
    // Skip if timeframe is invalid
    if (!timeframe || isNaN(parseInt(timeframe))) {
        logger.warn(`Skipping Redis storage for invalid timeframe: ${timeframe}`);
        return false;
    }
    const redisClient = await getRedisClient({ db: 0 });  // Sử dụng db1 cho candle data
    if (!redisClient) {
        logger.error('Redis client not available');
        return false;
    }

    try {

        const MAX_LEN = 1000;

        for (const candle of candleDf) {
            const parts = String(symbol).split(':');
            const provider = parts[0] || 'UNKNOWN';
            const sym = parts[1] || parts[0] || 'UNKNOWN';
            const bucketBase = `candle:${provider}:${sym}:${timeframe}`; // base prefix
            const keyPattern = `${bucketBase}:*`;

            // Use `candle.date_time` (preferred) to build the key in format `YYYY-MM-DD HH:mm:ss`.
            // If `date_time` is missing, fall back to `timestampMs` (ms number).
            // Example key: candle:CAPITALCOM:AU200AU:10:2025-12-19 08:40:00
            const dateKeyStr = candle.date_time
                ? moment.utc(candle.date_time).format('YYYY-MM-DD HH:mm:ss')
                : (candle.timestampMs ? String(candle.timestampMs) : String(Date.now()));
            const field = dateKeyStr;
            const key = `${bucketBase}:${field}`; // full hash key per candle (preserve old format)

            // Check if key already exists - if yes, skip both Hash and List processing
            const exists = await redisClient.exists(key);
            if (exists) {
                logger.debug(`Key already exists, skipping Hash and List: ${key}`);
                continue; // Skip to next candle
            }

            try {
                // Write the candle fields into the hash (single key per candle).
                console.log("Storing candle to Redis key", key);
                await redisClient.hSet(key, candle);
                logger.info(`Stored candle to Redis: ${key}`);

                const keys = await redisClient.keys(keyPattern);
                if (keys && keys.length > MAX_LEN) {
                    const removeCount = keys.length - MAX_LEN;

                    // Extract timestamp from key name (last segment after colon)
                    const keysWithTs = keys.map(k => {
                        // Extract the suffix after the bucketBase + ':'
                        const suffix = k.substring(bucketBase.length + 1);
                        // Try numeric parse first, otherwise parse using the known date format
                        let ts = Number(suffix);
                        if (!ts || Number.isNaN(ts)) {
                            const parsed = moment.utc(suffix, 'YYYY-MM-DD HH:mm:ss', true);
                            ts = parsed.isValid() ? parsed.valueOf() : 0;
                        }
                        return { k, ts };
                    });

                    // Sort ascending (oldest first) and pick the oldest removeCount keys
                    keysWithTs.sort((a, b) => a.ts - b.ts);
                    const toRemove = keysWithTs.slice(0, removeCount).map(x => x.k);

                    if (toRemove.length) {
                        // Delete the oldest hash keys
                        await redisClient.del(...toRemove);
                        logger.info(`Trimmed ${toRemove.length} old candle(s) from ${bucketBase}`);
                    }
                }

                // Xử lý Redis List
                const listKey = `${bucketBase}`;
                const timestampMs = String(field);
                const timestamp = candle.date_time
                    ? moment.utc(candle.date_time).format('YYYY-MM-DD HH:mm:ss')
                    : timestampMs;
                const value = `${timestamp}`;

                // Thêm vào đầu list (LPUSH) - nến mới nhất ở đầu
                await redisClient.lPush(listKey, value);
                logger.info(`Added to list ${listKey}: ${value}`);

                // Trim list để giữ tối đa 1000 entries (0..999)
                await redisClient.lTrim(listKey, 0, MAX_LEN - 1);
                
                const currentLen = await redisClient.lLen(listKey);
                if (currentLen === MAX_LEN) {
                    logger.info(`List ${listKey} trimmed to ${MAX_LEN} entries`);
                }

            } catch (e) {
                logger.error(`Redis write/trim error for ${key}: ${e && e.message}`);
            }
        }

        return true;
    } catch (error) {
        logger.error(`Error storing candles to Redis for ${symbol}: ${error}`, error.stack);
        return false;
    }
}

// Export các hàm
module.exports = {
    getAssetsList,
    getTimeframeList,
    handleOlvcReplaceCloseCandleToDbSession,
    handlePutCandleToRedis,
};