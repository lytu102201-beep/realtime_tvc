const https = require('https');
const path = require('path');
const os = require('os');
const fs = require('fs');
const { EventEmitter } = require('events');
const csvParser = require('csv-parser');
const dotenv = require('dotenv');
const tradingService = require('./services/trading_service');
const logger = require('./utils/logger');
const moment = require('moment-timezone');
const { TradingViewWebSocket, getShutdownFlag, setShutdownFlag, getKeepRunning, setKeepRunning, getIsJobClosing, setIsJobClosing } = require('./services/tvc_service');
const { initializeConsoleFixes } = require('./utils/console_fix');
const state = require('./utils/defaultdict')(() => ({
    last_realtime_candle: null,
    last_realtime_ts: null,
    current_candle_index: null,
    last_closed_ts: null,
    update_count: 0,
}));

// ⚠️ CRITICAL FIX: Initialize console fixes NGAY LẬP TỨC
const consoleFixes = initializeConsoleFixes();

dotenv.config();

// Read STOP_MODE env
const STOP_MODE = process.env.STOP_MODE || 'immediate'; // 'immediate' or 'wait_next'
logger.info(`🔧 STOP_MODE: ${STOP_MODE}`);
// Read FIRST_RUN env (mặc định chạy ngay lần đầu sau khi khởi động tiến trình)
// - Nếu muốn chờ lịch tiếp theo, đặt FIRST_RUN=false trong env
let isFirstRun = (typeof process.env.FIRST_RUN !== 'undefined') ? (process.env.FIRST_RUN === 'true') : true;
logger.info(`🔧 FIRST_RUN: ${isFirstRun}`)
    ;
function checkServerStatus() {
    return new Promise((resolve) => {
        const req = https.request({
            hostname: 'www.tradingview.com',
            port: 443,
            path: '/',
            method: 'HEAD',
            timeout: 1000,
        }, (res) => {
            resolve(res.statusCode === 200);
        });
        req.on('error', () => resolve(false));
        req.on('timeout', () => {
            req.destroy();
            resolve(false);
        });
        req.end();
    });
}

async function checkServerStatusWithRetry(maxAttempts = 3, delayMs = 1000) {
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        const ok = await checkServerStatus();
        if (ok) {
            if (attempt > 1) {
                logger.info(`✅ Server OK ở lần thử thứ ${attempt}/${maxAttempts}`);
            }
            return true;
        }
        logger.warn(`⚠️ Server không phản hồi (có thể 500) lần ${attempt}/${maxAttempts}`);
        if (attempt < maxAttempts) {
            await new Promise(r => setTimeout(r, delayMs));
        }
    }
    return false;
}

let realtimeConfig = null;
let ws = null;


function setConsoleTitle(title) {
    if (os.platform() === 'win32') {
        process.title = title;
    } else {
        console.log(`\x1b]0;${title}\x07`);
    }
}

const realtimeConfigPath = process.pkg
    ? path.join(path.dirname(process.execPath), 'realtime_config.json')
    : path.join(__dirname, 'realtime_config.json');

if (!fs.existsSync(realtimeConfigPath)) {
    logger.info(`Tạo mới realtime_config.json tại ${realtimeConfigPath}`);
    fs.writeFileSync(realtimeConfigPath, JSON.stringify({ last_time: '', symbol: [], timeframe: {} }, null, 4), 'utf-8');
}

function loadRealtimeConfig() {
    try {
        logger.info(`Thử tải realtime_config.json từ ${realtimeConfigPath}`);
        realtimeConfig = JSON.parse(fs.readFileSync(realtimeConfigPath, 'utf-8'));
        logger.info('✅ Tải cấu hình realtime thành công');
        return realtimeConfig;
    } catch (e) {
        logger.error(`❌ Tải cấu hình realtime thất bại: ${e.message}`);
        return null;
    }
}

async function setupMessageHandler(wsInstance, rawSymbols, receivedData, TIMEFRAMES, collectionTime) {
    let consecutiveErrors = 0;
    const maxConsecutiveErrors = 10;
    let hasLoggedFirstData = false;

    logger.info(`Handler started`);

    const handler = async (res) => {
        try {
            res = res.toString();
            if (!res || !res.trim()) return;
            consecutiveErrors = 0;
            wsInstance.lastMessageTime = Date.now() / 1000;

            if (res.includes('~h~')) {
                const heartbeatMsg = wsInstance.extractHeartbeat(res);
                if (heartbeatMsg) {
                    //logger.info(`Heartbeat received: ${heartbeatMsg}`);
                    await wsInstance.send(heartbeatMsg);
                    logger.info(`Echoed heartbeat: ${heartbeatMsg}`);
                }
            }

            const messages = wsInstance._parseMessages(res);
            for (const message of messages) {
                if (!wsInstance.keepRunning || getShutdownFlag()) return;
                try {
                    const data = JSON.parse(message);
                    const messageType = data.m || '';
                    const chartId = (data.p || [null])[0];
                    let [symbol, timeframe] = ['Unknown', 'Unknown'];

                    // Debug: Log messageType và chartId để kiểm tra
                    if (messageType === 'timescale_update') {
                        logger.info(`📩 Received timescale_update for chartId=${chartId}`);
                    }

                    // Giữ nguyên logic
                    Object.entries(wsInstance.symbolToChart).forEach(([key, value]) => {
                        if (value[0] === chartId) {
                            const parts = key.split(':');
                            [symbol, timeframe] = [key, parts[parts.length - 1]];
                        }
                    });

                    // Debug: Log nếu không tìm thấy symbol
                    if (symbol === 'Unknown') {
                        logger.warn(`⚠️ Unknown symbol for chartId: ${chartId} (messageType=${messageType}), available chartIds: ${Object.values(wsInstance.symbolToChart).map(v => v[0]).join(', ')}`);
                        continue; // Skip processing unknown symbols
                    }

                    timeframe = parseInt(timeframe) || 1;


                    if (messageType === 'timescale_update') {
                        if (!hasLoggedFirstData) {
                            logger.info(`⏰ Nhận historical data đầu tiên từ TradingView: ${moment.utc().format('HH:mm:ss,SSS')} symbol=${symbol} timeframe=${timeframe}`);
                            hasLoggedFirstData = true;
                        }

                        const processedData = ws.processRawData(data, symbol, timeframe, chartId, 'HISTORICAL');
                        if (processedData && processedData.length >= 3) {
                            // Convert to DataFrame-like structure
                            let df = processedData.map(item => ({
                                'provider:symbol': item['provider:symbol'],
                                timeframe: timeframe,
                                timestamp: item.timestamp,
                                open: item.open,
                                high: item.high,
                                low: item.low,
                                close: item.close,
                                volume: item.volume,
                                timestampMs: item.timestampMs,
                            }));


                            const baseSymbol = `${symbol.split(':')[0]}:${symbol.split(':')[1]}`;
                            const matchingRaw = rawSymbols.find(rs => rs[0] && rs[0].startsWith(baseSymbol));

                            try {

                                let providerCode, symbolName, timeframeType;
                                if (matchingRaw) {
                                    const parts = matchingRaw[0].split(':');
                                    if (parts.length >= 4) {
                                        providerCode = parts[0];
                                        symbolName = parts[1].replace(/&/g, 'AND');
                                        const assetId = parts[2];
                                        const providerId = parts[3];
                                    } else {
                                        logger.warn(`Định dạng raw_symbol không hợp lệ: ${matchingRaw[0]}`);
                                        return;
                                    }
                                } else {
                                    // Fallback: parse from symbol
                                    const parts = symbol.split(':');
                                    providerCode = parts[0];
                                    symbolName = parts[1];
                                    logger.debug(`Sử dụng fallback cho ${baseSymbol}: provider=${providerCode}, symbol=${symbolName}`);
                                }

                                timeframeType = TIMEFRAMES[timeframe] ? TIMEFRAMES[timeframe][0] : 'M1';

                                df.forEach(row => {
                                    row.symbol = symbolName; // e.g., BTCUSD
                                    row.timeframe_type = timeframeType;
                                    row.provider_code = providerCode; // e.g., BINANCE or OKX
                                    row.date_time = row.timestamp;
                                    // keep OHLCV as is
                                    row.open = row.open;
                                    row.high = row.high;
                                    row.low = row.low;
                                    row.close = row.close;
                                    row.volume = row.volume;
                                    row.timestampMs = row.timestampMs;
                                });
                            } catch (error) {
                                logger.error(`Lỗi khi xử lý thông tin symbol: ${error.message}`);
                                return;
                            }

                            // Reorder columns
                            df = df.map(row => ({
                                symbol: row.symbol,
                                timeframe_type: row.timeframe_type,
                                provider_code: row.provider_code,
                                date_time: row.date_time,
                                open: row.open,
                                high: row.high,
                                low: row.low,
                                close: row.close,
                                volume: row.volume,
                                timestampMs: row.timestampMs
                            }));

                            logger.info(`Processed ${df.length} records for ${symbol} ${timeframe}m`);

                            // Display last 3 rows in a formatted table (including forming candle)
                            const lastThreeRows = df.slice(-3);

                            logger.info(`[HISTORICAL] OHLCV Data - ${symbol} (Timeframe: ${timeframe}m) - ${df.length} records`);
                            logger.info('📊 Last 3 Candles:');
                            // Added Provider column as first column
                            logger.info('┌──────────┬─────────────┬──────┬─────────────────────────┬─────────┬─────────┬─────────┬─────────┬────────────┐');
                            logger.info('│ Provider │ Symbol      │ TF   │ Time                    │ Open    │ High    │ Low     │ Close   │ Volume     │');
                            logger.info('├──────────┼─────────────┼──────┼─────────────────────────┼─────────┼─────────┼─────────┼─────────┼────────────┤');
                            lastThreeRows.forEach(row => {
                                logger.info(`│ ${String(row.provider_code || '').padEnd(8)} │ ${row.symbol.padEnd(11)} │ ${row.timeframe_type.padEnd(4)} │ ${row.date_time} │ ${row.open.toFixed(4).padEnd(7)} │ ${row.high.toFixed(4).padEnd(7)} │ ${row.low.toFixed(4).padEnd(7)} │ ${row.close.toFixed(4).padEnd(7)} │ ${row.volume.toFixed(5).padEnd(10)} │`);
                            });
                            logger.info('└──────────┴─────────────┴──────┴─────────────────────────┴─────────┴─────────┴─────────┴─────────┴────────────┘');

                            // Function to check if the last 3 candles are valid sequence for 45m or 90m timeframe
                            function isValidCandleSequence(df, timeframe, expectedTs) {
                                // Kiểm tra nếu df có ít nhất 3 candles và timeframe là 45 hoặc 90 phút.
                                // Kiểm tra 3 cây nến có liên tục với khoảng cách đúng timeframe phút (45 hoặc 90).
                                if (df.length < 3 || (timeframe !== 45 && timeframe !== 90)) return false;
                                const candles = df.slice(-3); // last 3 candles
                                // Check if candles are consecutive with correct interval
                                for (let i = 1; i < candles.length; i++) {
                                    const prev = moment.utc(candles[i - 1].date_time);
                                    const curr = moment.utc(candles[i].date_time);
                                    if (!curr.isSame(prev.clone().add(timeframe, 'minutes'), 'minute')) return false;
                                }
                                return true;
                            }

                            async function handleDatabase(df, candleDf, expectedTs) {
                                if (!((timeframe === 45 || timeframe === 90) && !isValidCandleSequence(df, timeframe, expectedTs))) {
                                    await Promise.all([
                                        tradingService.handleOlvcReplaceCloseCandleToDbSession(candleDf, symbol, timeframe),
                                        tradingService.handlePutCandleToRedis(candleDf, symbol, timeframe)
                                    ]);
                                }
                            }

                            // Note: legacy candidate generator removed — selection now uses pattern-detection
                            //Check theo nến chỉ định

                            if (df.length > 0) {
                                // expected_ts used by DB/validation logic (previous behaviour)
                                const expected_ts = collectionTime.clone().subtract(timeframe, 'minutes');
                                let closedCandle = null;
                                // Lấy 3 nến cuối từ data để xác định pattern và tạo danh sách xác định
                                const last3Candles = df.slice(-3);
                                
                                if (last3Candles.length >= 2) {
                                    // Tính khoảng cách giữa các nến để xác định pattern
                                    const intervals = [];
                                    for (let i = 1; i < last3Candles.length; i++) {
                                        const prev = moment.utc(last3Candles[i - 1].date_time);
                                        const curr = moment.utc(last3Candles[i].date_time);
                                        intervals.push(curr.diff(prev, 'minutes'));
                                    }

                                    // Lấy khoảng cách phổ biến nhất (mode) hoặc khoảng cách cuối
                                    const detectedInterval = intervals[intervals.length - 1];
                                    const isDailyOrBigger = timeframe >= 1440;
                                    logger.debug(`Detected interval from last 3 candles: ${detectedInterval} minutes for ${symbol}:${timeframe} (dailyOrBigger=${isDailyOrBigger})`);

                                    // Tạo danh sách xác định: 3 nến cuối + 1 nến tương lai
                                    // For daily or larger timeframes, use day-aligned starts and day increments
                                    let determinationList;
                                    if (isDailyOrBigger) {
                                        // calculate interval in days (fallback to 1 day)
                                        const detectedDays = Math.max(1, Math.round(detectedInterval / 1440));
                                        determinationList = last3Candles.map(c => moment.utc(c.date_time).startOf('day'));
                                        const lastCandle = determinationList[determinationList.length - 1];
                                        const futureCandle = lastCandle.clone().add(detectedDays, 'days');
                                        determinationList.push(futureCandle);
                                    } else {
                                        determinationList = last3Candles.map(c => moment.utc(c.date_time));
                                        const lastCandle = moment.utc(last3Candles[last3Candles.length - 1].date_time);
                                        const futureCandle = lastCandle.clone().add(detectedInterval, 'minutes');
                                        determinationList.push(futureCandle);
                                    }
                                    
                                    logger.info(`Determination list for ${symbol}-${timeframe}: ${determinationList.map(c => c.format()).join(', ')}`);
                                    
                                    // Xác định nến đóng dựa trên collectionTime
                                    
                                    for (let i = determinationList.length - 1; i >= 0; i--) {
                                        const candleStart = determinationList[i];
                                        // For daily-type timeframes, use day granularity to find match and compute end accordingly
                                        const candleEnd = (timeframe >= 1440)
                                            ? candleStart.clone().add(Math.round(timeframe / 1440), 'days')
                                            : candleStart.clone().add(timeframe, 'minutes');

                                        // Kiểm tra candle có trong data không (bỏ qua nến tương lai)
                                        const foundCandle = df.find(row => {
                                            const rowMoment = moment.utc(row.date_time);
                                            return (timeframe >= 1440)
                                                ? rowMoment.isSame(candleStart, 'day')
                                                : rowMoment.isSame(candleStart, 'minute');
                                        });
                                        if (!foundCandle) {
                                            logger.debug(`Candle ${candleStart.format()} not in data (future or missing)`);
                                            continue;
                                        }
                                        
                                        if (candleEnd.isAfter(collectionTime)) {
                                            // Nến này đang hình thành (thời gian kết thúc > hiện tại)
                                            logger.debug(`Candle ${candleStart.format()} is forming (ends at ${candleEnd.format()})`);
                                            continue;
                                        }
                                        
                                        // Nến này đã đóng hoàn toàn và có trong data
                                        closedCandle = foundCandle;
                                        logger.info(`✅ Selected CLOSED candle: ${candleStart.format()} (ends at ${candleEnd.format()}) for ${symbol}:${timeframe}`);
                                        break;
                                    }
                                    
                                    // Fallback: nếu không tìm thấy trong determination list, lấy nến đã đóng gần nhất
                                    if (!closedCandle) {
                                        const priorCandidates = df.filter(row => {
                                            const startTime = moment.utc(row.date_time);
                                            const endTime = startTime.clone().add(timeframe, 'minutes');
                                            return endTime.isSameOrBefore(collectionTime, 'minute');
                                        }).sort((a, b) => moment.utc(b.date_time).valueOf() - moment.utc(a.date_time).valueOf());
                                        
                                        if (priorCandidates.length) {
                                            closedCandle = priorCandidates[0];
                                            const candleEnd = moment.utc(closedCandle.date_time).add(timeframe, 'minutes').format('YYYY-MM-DD HH:mm');
                                            logger.info(`Fallback: using newest CLOSED candle ${closedCandle.date_time} (ends at ${candleEnd}) for ${symbol}:${timeframe}`);
                                        } else {
                                            logger.warn(`⚠️ No closed candle found for ${symbol}:${timeframe} at collection ${collectionTime.format('YYYY-MM-DD HH:mm')}`);
                                        }
                                    }
                                } else {
                                    logger.warn(`⚠️ Not enough candles (need at least 2) to determine pattern for ${symbol}:${timeframe}`);
                                }

                                if (closedCandle) {
                                    // Process closed candle
                                    // Normalize symbol to provider:symbol so it matches configured `filteredSymbols`
                                    const baseSymbolKey = `${baseSymbol}`; // e.g. CAPITALCOM:BTCUSD
                                    const key = `${baseSymbolKey}:${timeframe}`;
                                    console.log(key);
                                    if (receivedData.has(key)) return; // Đã xử lý rồi

                                    const getTimeCurrent = moment.utc().format('YYYY-MM-DD HH:mm:ss,SSS');
                                    logger.info(`⏰ Thời gian lấy nến close: ${getTimeCurrent}`);

                                    // closedCandle.date_time is the candle START time in the df (e.g., 06:20 for 06:20-06:25)
                                    // compute close time for display (and optionally DB) as start + timeframe minutes
                                    const closeMoment = moment.utc(closedCandle.date_time).add(timeframe, 'minutes');
                                    const closeTimeStr = closeMoment.format('YYYY-MM-DD HH:mm:ss');

                                    const candleDf = [{
                                        // keep original start time in payload, but also include close_time for clarity
                                        date_time: closedCandle.date_time,
                                        close_time: closeTimeStr,
                                        open: closedCandle.open,
                                        high: closedCandle.high,
                                        low: closedCandle.low,
                                        close: closedCandle.close,
                                        volume: closedCandle.volume,
                                        timestampMs: closedCandle.timestampMs,
                                    }];

                                    try {
                                        await handleDatabase(df, candleDf, expected_ts);

                                        // Display HISTORICAL CLOSED CANDLE in a formatted table
                                        logger.info('🔄 HISTORICAL CLOSED CANDLE');
                                        // Bảng có thêm cột Provider đứng đầu
                                        logger.info('┌──────────┬─────────────┬──────┬─────────────────────────┬─────────┬─────────┬─────────┬─────────┬────────────┐');
                                        logger.info('│ Provider │ Symbol      │ TF   │ Time                    │ Open    │ High    │ Low     │ Close   │ Volume     │');
                                        logger.info('├──────────┼─────────────┼──────┼─────────────────────────┼─────────┼─────────┼─────────┼─────────┼────────────┤');
                                        const timeDisplay = `${closedCandle.date_time}`; // start time
                                        logger.info(`│ ${String(closedCandle.provider_code || '').padEnd(8)} │ ${closedCandle.symbol.padEnd(11)} │ ${closedCandle.timeframe_type.padEnd(4)} │ ${timeDisplay.padEnd(23)} │ ${closedCandle.open.toFixed(4).padEnd(7)} │ ${closedCandle.high.toFixed(4).padEnd(7)} │ ${closedCandle.low.toFixed(4).padEnd(7)} │ ${closedCandle.close.toFixed(4).padEnd(7)} │ ${closedCandle.volume.toFixed(5).padEnd(10)} │`);
                                        logger.info('└──────────┴─────────────┴──────┴─────────────────────────┴─────────┴─────────┴─────────┴─────────┴────────────┘');

                                        logger.info(`✅ Lưu nến đóng historical cho ${symbol}`);
                                        logger.info('='.repeat(80));

                                        receivedData.add(key);

                                    } catch (e) {
                                        logger.error(`❌ Lỗi khi lưu nến historical: ${e.message}`);
                                    }
                                } else {
                                    logger.debug(`⏳ Không tìm thấy nến đóng cho ${symbol}:${timeframe} tại collection ${collectionTime.format('YYYY-MM-DD HH:mm')}`);
                                }
                            }

                        }
                    }


                } catch (e) {
                    consecutiveErrors++;
                    // Log error with a short snippet of the message to help debugging malformed/partial data
                    const snippet = (typeof message === 'string') ? message.slice(0, 300) : String(message);
                    logger.error(`❌ Lỗi phân tích tin nhắn (${consecutiveErrors}/${maxConsecutiveErrors}): ${e && e.message ? e.message : String(e)}; snippet: ${snippet}`);
                    if (e && e.stack) logger.debug(e.stack);

                    // Only mark connection false when consecutive errors exceed threshold (unchanged behaviour)
                    if (consecutiveErrors > maxConsecutiveErrors) {
                        logger.error(`❌ Quá nhiều lỗi phân tích, ngắt kết nối`);
                        wsInstance.connected = false;
                    }
                }
            }
        } catch (e) {
            consecutiveErrors++;
            logger.error(`❌ Lỗi xử lý tin nhắn: ${e.message}`);
            if (consecutiveErrors > maxConsecutiveErrors) {
                wsInstance.connected = false;
            }
        }
    };

    wsInstance.setMessageHandler(handler);

    logger.info(`Handler finished`);
    return; // Không cần trả về gì nữa
}

async function main(duration = 60) {
    try {
        // 🔄 Reset state cho mỗi lần chạy mới
        for (const key in state) {
            if (state.hasOwnProperty(key)) {
                state[key] = {
                    last_realtime_candle: null,
                    last_realtime_ts: null,
                    current_candle_index: null,
                    last_closed_ts: null,
                    update_count: 0,
                };
            }
        }
        logger.info('🔄 Đã reset state cho cycle mới');

        ws = new TradingViewWebSocket();
        const scriptName = path.basename(__filename);
        setConsoleTitle(`TradingView WS - ${scriptName}`);
        logger.info(`Khởi động: ${scriptName}`);

        // Bước 1: Tải cấu hình
        logger.info('📋 Bước 1: Tải cấu hình realtime...');
        realtimeConfig = loadRealtimeConfig();
        if (!realtimeConfig) throw new Error('Tải cấu hình thất bại');

        const timeframeConfig = realtimeConfig.timeframe || {};
        const symbolConfig = realtimeConfig.symbol || [];
        const timeframeConfigFormatted = {};
        Object.entries(timeframeConfig).forEach(([tfStr, minutes]) => {
            timeframeConfigFormatted[String(minutes)] = [tfStr, minutes];
        });

        let TIMEFRAMES = timeframeConfigFormatted;
        if (!Object.keys(TIMEFRAMES).length) {
            const rawTimeframe = await tradingService.getTimeframeList();
            rawTimeframe.forEach(tf => {
                const minutes = Number.isInteger(parseInt(tf[1])) ? parseInt(tf[1]) : tf[2] / 60;
                TIMEFRAMES[String(tf[1])] = [tf[0], minutes];
            });
        }

        let configuredSymbols = [];
        let rawSymbols = await tradingService.getAssetsList();
        rawSymbols = rawSymbols.map(s => s[0] ? [s[0].replace(/&/g, 'AND')] : null).filter(Boolean);

        if (symbolConfig.length) {
            symbolConfig.forEach(symbol => {
                if (!symbol.includes(':')) return;
                const [provider, sym, currency] = symbol.split(':');
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    configuredSymbols.push([(provider + ':' + sym), tfCall, currency]);
                });
            });
        } else {
            rawSymbols.forEach(s => {
                const symbol = s[0].split(':')[0] + ':' + s[0].split(':')[1];
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    const currency = s[0].split(':')[4] || '';
                    configuredSymbols.push([symbol, tfCall, currency]);
                });
            });
        }

        // Lọc symbols theo thời gian hiện tại
        function getTimeframes(currentTime = new Date()) {
            let currentMinute = currentTime.getUTCMinutes();
            if (currentTime.getUTCSeconds() > 0 || currentTime.getUTCMilliseconds() > 0) currentMinute += 1;
            const timeMapping = {
                5: [5], 10: [5, 10], 15: [5, 15, 45], 20: [5, 10, 20], 25: [5],
                30: [5, 10, 15, 30, 45, 90], 35: [5], 40: [5, 10, 20],
                45: [5, 15, 45], 50: [5, 10], 55: [5], 60: [5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 240, 360, 1440]
            };
            let current5min = Math.floor(currentMinute / 5) * 5;
            if (current5min === 0) current5min = 60;
            return timeMapping[current5min] || [5];
        }

        const currentTime = new Date();
        const validTimeframes = getTimeframes(currentTime);
        const filteredSymbols = configuredSymbols.filter(([sym, tf]) => validTimeframes.includes(parseInt(tf)));
        console.log(filteredSymbols)
        logger.info(`📊 Timeframes hợp lệ cho khối này: ${validTimeframes.join(', ')} | Symbols được lọc: ${filteredSymbols.length}/${configuredSymbols.length}`);

        const now = moment.utc();
        const totalMinutes = now.hour() * 60 + now.minute();
        const alignedTotalMinutes = Math.floor(totalMinutes / 5) * 5;
        let collectionTime = now.clone().startOf('minute').set({
            hour: Math.floor(alignedTotalMinutes / 60),
            minute: alignedTotalMinutes % 60,
            second: 0,
            millisecond: 0
        });
        if (collectionTime.isAfter(now)) {
            collectionTime = collectionTime.subtract(5, 'minutes');
        }
        logger.info(`⏰ Collection time: ${collectionTime.format('YYYY-MM-DD HH:mm:ss')}`);

    // Bước 2: Tải token và kiểm tra server (có retry)
    logger.info('🔑 Bước 2: Tải token...');
    logger.info('🔍 Bước 2.5: Kiểm tra trạng thái server (tối đa 3 lần)...');

        const isPackaged = process.pkg !== undefined;
        const csvPath = isPackaged
            ? path.join(path.dirname(process.execPath), '..', 'gen_token', 'websocket_tokens.csv')
            : path.join(__dirname, 'nodeapp', 'websocket_tokens.csv');

        logger.info(`📂 Tìm CSV tại: ${csvPath}`);
        if (!fs.existsSync(csvPath)) {
            throw new Error(`Không tìm thấy CSV: ${csvPath}`);
        }

        // Load token trước
        const results = await new Promise((resolve, reject) => {
            const data = [];
            fs.createReadStream(csvPath)
                .pipe(csvParser())
                .on('data', row => data.push(row))
                .on('end', () => resolve(data))
                .on('error', reject);
        });
        // Kiểm tra server với retry
        const serverOk = await checkServerStatusWithRetry(3, 1000);

        if (!results.length || !results[results.length - 1].token) {
            throw new Error('Định dạng CSV không hợp lệ');
        }

        const authToken = results[results.length - 1].token;
        ws.storeAuthToken(authToken);
        ws.authCookies = Buffer.from(results[results.length - 1].cookies, 'base64').toString('utf-8');
        logger.info('✅ Bước 2: Tải token thành công');

        if (!serverOk) {
            logger.error('❌ Server TradingView không khả dụng sau 3 lần thử – thoát để supervisor restart ngay');
            process.exit(1);
        }
        logger.info('✅ Server TradingView khả dụng (qua kiểm tra 3 lần tối đa)');

        // Bước 3: Kết nối WebSocket
        logger.info('📡 Bước 3: Kết nối WebSocket...');
        setShutdownFlag(false);

        // Kết nối WebSocket (đơn giản, không fail-fast/onFatal5xx)
        const maxConnectRetries = 3;
        let connected = false;
        for (let attempt = 0; attempt < maxConnectRetries; attempt++) {
            logger.info(`🔌 Thử kết nối WebSocket lần ${attempt + 1}/${maxConnectRetries}`);
            if (await ws.connect()) {
                connected = true;
                break;
            }
            logger.error(`❌ Thử kết nối lần ${attempt + 1} thất bại`);
            if (attempt < maxConnectRetries - 1) {
                await new Promise(r => setTimeout(r, 1000)); // Backoff 1000ms
            }
        }

        if (!connected) {
            throw new Error('Kết nối WebSocket thất bại sau các lần thử');
        }

        // Bước 4: Thiết lập symbols
        logger.info('📤 Bước 4: Thiết lập biểu tượng...');
        const receivedData = new Set(); // Track symbols that have received data
        ws.storeSymbols(filteredSymbols);
        await setupMessageHandler(ws, rawSymbols, receivedData, TIMEFRAMES, collectionTime);
        // Reset metrics cho cycle này để tổng kết cuối cycle
        if (typeof ws.resetMetrics === 'function') {
            ws.resetMetrics();
        }

        let setupSuccess = true;
        try {
            await ws.sendAuthToken(ws.authToken);
            //Cách 1: Setup symbols tuần tự chậm lại
            // for (let i = 0; i < filteredSymbols.length; i++) {
            //     const [symbol, timeframe, currency] = filteredSymbols[i];
            //     if (!ws.keepRunning || getShutdownFlag()) break;
            //     const [success] = await ws.setupSymbol(symbol, timeframe, currency);
            //     if (!success) setupSuccess = false;
            //     if (i < filteredSymbols.length - 1) await new Promise(r => setTimeout(r, 200));
            // }

            // Cách 2: Chạy setup symbols parallel để tăng tốc
            const setupPromises = filteredSymbols.map(async ([symbol, timeframe, currency]) => {
                if (!ws.keepRunning || getShutdownFlag()) return [false];
                return await ws.setupSymbol(symbol, timeframe, currency);
            });
            const results = await Promise.all(setupPromises);
            setupSuccess = results.every(([success]) => success);
            ///////////////////////////////////////////////////////////////////
        } catch (e) {
            logger.error(`❌ Lỗi thiết lập: ${e.message}`);
            setupSuccess = false;
        }

        if (!setupSuccess) {
            logger.error('⚠️ Một số symbol thiết lập thất bại, tiếp tục với lịch trình tiếp theo');
        }

        // Bước 6: Chờ nhận historical data
        logger.info('⏳ Bước 6: Chờ nhận historical data...');
        const startWait = Date.now();
        const timeout = 30000; // 30 seconds timeout
        while (ws.keepRunning && !getShutdownFlag() && (Date.now() - startWait < timeout)) {
            if (receivedData.size >= filteredSymbols.length) {
                logger.info(`✅ Đã nhận đủ data cho tất cả ${filteredSymbols.length} symbols`);
                break;
            }
            await new Promise(r => setTimeout(r, 100));
        }

        if (receivedData.size < filteredSymbols.length) {
            logger.warn(`⚠️ Chỉ nhận được ${receivedData.size}/${filteredSymbols.length} symbols trong ${timeout / 1000}s`);
            // Normalize timeframe when building key to match how we added to receivedData (number-based)
            const missingSymbols = filteredSymbols.filter(([sym, tf]) => !receivedData.has(`${sym}:${parseInt(tf)}`));
            logger.warn(`Missing symbols count: ${missingSymbols.length}`);
            if (missingSymbols.length > 0) {
                logger.warn('📋 Danh sách symbol và timeframe không nhận được data:');
                missingSymbols.forEach(([sym, tf, currency]) => {
                    logger.warn(`  - ${sym} (${tf}m)`);
                });
            }
        }

        logger.info(`📊 Thống kê: ${receivedData.size} symbols nhận được data trong phiên này`);

        // Đóng WebSocket sau khi nhận data
        logger.info('🔌 Đóng WebSocket sau khi hoàn thành historical data...');

    } catch (e) {
        logger.error(`💥 Lỗi chính: ${e.message}`);
        throw e;
    } finally {
        if (ws) {
            try {
                setIsJobClosing(true);
                await ws.close(false);
                logger.info('✅ WebSocket đã đóng hoàn toàn và tất cả kết nối đã terminate');
            } catch (e) {
                logger.error(`❌ Lỗi khi đóng WebSocket: ${e.message}`);
            }
        }
        setIsJobClosing(false);
        // Delay nhỏ để đảm bảo WS cũ close hoàn toàn
        await new Promise(r => setTimeout(r, 2000));
        logger.info('🔄 Đã reset trạng thái, sẵn sàng cho job mới như hoàn toàn mới');
    }
}

async function runScheduledJob(duration = 60) {
    logger.info('🚀 Bắt đầu công việc theo lịch...');
    try {
        await main(duration);
        logger.info('✅ Hoàn thành công việc theo lịch');
        return true;
    } catch (e) {
        logger.error(`❌ Công việc thất bại: ${e && e.message ? e.message : String(e)}`);
        if (e.message && e.message.includes('Kết nối WebSocket thất bại')) {
            logger.error('💣 Lỗi kết nối WebSocket không phục hồi – thoát process với code 100 để supervisor restart');
            // Cleanup sẽ chạy trong finally, sau đó ta exit.
            // Trả về mã đặc biệt để vòng lặp bên ngoài xử lý exit.
            return 'fatal_connect';
        }
        return false; // các lỗi khác giữ nguyên logic (ghi nhận thất bại bình thường)
    } finally {
        if (ws) {
            try {
                setIsJobClosing(true);
                await ws.close(false);
                logger.info('✅ WebSocket đã đóng hoàn toàn và tất cả kết nối đã terminate');
            } catch (e) {
                logger.error(`❌ Lỗi khi đóng WebSocket: ${e.message}`);
            }
        }
        setIsJobClosing(false);
        // Delay nhỏ để đảm bảo WS cũ close hoàn toàn
        await new Promise(r => setTimeout(r, 1000));
        logger.info('🔄 Đã reset trạng thái, sẵn sàng cho job mới như hoàn toàn mới');
        logger.info('✅ Đã dọn dẹp sau công việc theo lịch');
    }
}

async function run() {
    logger.info('Khởi động lịch trình...');
    const maxConsecutiveFailures = 5; // Tăng từ 3 lên 5 để retry nhiều hơn khi server down
    let consecutiveFailures = 0;

    // Giữ nguyên giá trị isFirstRun theo env; mặc định true để sau khi restart sẽ chạy ngay một job

    // ⚠️ FIX: Thêm keepalive timer để chống freeze
    const keepaliveInterval = setInterval(() => {
        if (getKeepRunning()) {
            logger.debug(`💓 Keepalive: ${moment.utc().format('HH:mm:ss')}`);
            // Force flush stdout để đảm bảo không bị buffer
            if (process.stdout.write) {
                process.stdout.write('');
            }
        }
    }, 30000); // Mỗi 30 giây

    try {
        while (getKeepRunning()) {
            try {
                // Chạy job ngay nếu là lần đầu hoặc retry
                if (isFirstRun || consecutiveFailures > 0) {
                    const duration = 60;
                    const result = await runScheduledJob(duration);
                    isFirstRun = false;
                    if (result === 'retry_immediately') {
                        logger.info('🔄 Lỗi kết nối WebSocket, thử lại ngay lập tức');
                        await new Promise(r => setTimeout(r, 3500));
                        continue;
                    } else if (result) {
                        consecutiveFailures = 0;
                    } else {
                        consecutiveFailures++;
                        if (consecutiveFailures >= maxConsecutiveFailures) {
                            logger.error('❌ Đạt tối đa số lần thất bại liên tiếp, chờ lịch trình tiếp theo');
                            consecutiveFailures = 0;
                        } else {
                            await new Promise(r => setTimeout(r, 2000));
                            continue;
                        }
                    }
                }

                // Tính nextTrigger dựa trên khung 5 phút + 7 giây
                const now = new Date();
                const minute = now.getUTCMinutes();
                let nextTrigger = new Date(now);

                let nextMinute = Math.ceil(minute / 5) * 5;
                let carry = 0;
                if (nextMinute >= 60) {
                    nextMinute -= 60;
                    carry = 1;
                }
                nextTrigger.setUTCHours(now.getUTCHours() + carry);
                nextTrigger.setUTCMinutes(nextMinute, 7, 0); // Chạy lúc :07 giây

                // Nếu nextTrigger đã qua, thêm 5 phút
                if (nextTrigger <= now) {
                    nextTrigger.setUTCMinutes(nextTrigger.getUTCMinutes() + 5);
                    if (nextTrigger.getUTCMinutes() >= 60) {
                        nextTrigger.setUTCMinutes(nextTrigger.getUTCMinutes() - 60);
                        nextTrigger.setUTCHours(nextTrigger.getUTCHours() + 1);
                    }
                }

                const secondsToWait = (nextTrigger - now) / 1000;
                logger.info(`⏰ Công việc tiếp theo: ${moment.utc(nextTrigger).format('HH:mm:ss')} UTC (${secondsToWait.toFixed(1)}s)`);

                // Chờ đến nextTrigger
                const sleepInterval = 3500;
                const totalSleepMs = secondsToWait * 1000;
                let sleptMs = 0;

                while (sleptMs < totalSleepMs && getKeepRunning() && !getShutdownFlag()) {
                    const remainingMs = Math.min(sleepInterval, totalSleepMs - sleptMs);
                    await new Promise(r => setTimeout(r, remainingMs));
                    sleptMs += remainingMs;

                    if (sleptMs % 60000 < sleepInterval) {
                        const remainingSec = Math.floor((totalSleepMs - sleptMs) / 1000);
                        logger.debug(`⏳ Chờ job tiếp theo: ${remainingSec}s`);
                    }
                }

                if (!getKeepRunning() || getShutdownFlag()) break;

                // Chạy job theo lịch
                const duration = 60;
                const result = await runScheduledJob(duration);
                if (result === 'fatal_connect') {
                    logger.error('� Fatal connect failure – exiting with code 100 (no scheduling next job)');
                    process.exit(100);
                } else if (result) {
                    consecutiveFailures = 0;
                } else {
                    consecutiveFailures++;
                    if (consecutiveFailures >= maxConsecutiveFailures) {
                        logger.error('❌ Đạt tối đa số lần thất bại liên tiếp, chờ lịch trình tiếp theo');
                        consecutiveFailures = 0;
                    } else {
                        await new Promise(resolve => setTimeout(resolve, 2000));
                        continue;
                    }
                }
            }
            catch (e) {
                consecutiveFailures++;
                logger.error(`❌ Lỗi lịch trình: ${e.message}`);
                if (consecutiveFailures >= maxConsecutiveFailures) {
                    logger.error('❌ Đạt tối đa số lần thất bại liên tiếp, chờ lịch trình tiếp theo');
                    consecutiveFailures = 0;
                }
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
        }
        clearInterval(keepaliveInterval);
        logger.info('🛑 Scheduler loop đã dừng');
    } finally {
        // Cleanup if needed
    }
}

// Xử lý tín hiệu
process.on('SIGINT', async () => {
    logger.info('🛑 Nhận tín hiệu SIGINT');
    setKeepRunning(false);
    setShutdownFlag(true);
    if (consoleFixes && consoleFixes.cleanup) {
        consoleFixes.cleanup();
    }
    if (ws) await ws.close(false);
    process.exit(0);
});

process.on('SIGTERM', async () => {
    logger.info('🛑 Nhận tín hiệu SIGTERM');
    setKeepRunning(false);
    setShutdownFlag(true);
    if (consoleFixes && consoleFixes.cleanup) {
        consoleFixes.cleanup();
    }
    if (ws) await ws.close(false);
    process.exit(0);
});

// Global handlers: log, try graceful cleanup, but avoid immediate process.exit to keep scheduler alive if possible.
process.on('uncaughtException', async (error) => {
    try {
        logger.error(`💥 Lỗi không bắt được: ${error && error.message ? error.message : String(error)}`);
        setKeepRunning(false);
        setShutdownFlag(true);
        if (consoleFixes && consoleFixes.cleanup) {
            try { consoleFixes.cleanup(); } catch (e) { logger.warn(`⚠️ Cleanup lỗi: ${e && e.message}`); }
        }
        if (ws) {
            try { await ws.close(false); } catch (e) { logger.warn(`⚠️ Lỗi khi đóng WS trong uncaughtException: ${e && e.message}`); }
        }
        // Do not call process.exit here; keep process running to let scheduler decide next steps.
        logger.warn('⚠️ Vẫn giữ tiến trình chạy sau uncaughtException; đặt cờ dừng để scheduler xử lý.');
    } catch (e) {
        // If even the handler fails, log and attempt to exit as last resort
        try { logger.error(`💥 Lỗi trong uncaughtException handler: ${e && e.message}`); } catch (_) { }
    }
});

process.on('unhandledRejection', async (reason, promise) => {
    try {
        logger.error(`💥 Unhandled Rejection: ${reason && reason.message ? reason.message : String(reason)}`);
        setKeepRunning(false);
        setShutdownFlag(true);
        if (consoleFixes && consoleFixes.cleanup) {
            try { consoleFixes.cleanup(); } catch (e) { logger.warn(`⚠️ Cleanup lỗi: ${e && e.message}`); }
        }
        if (ws) {
            try { await ws.close(false); } catch (e) { logger.warn(`⚠️ Lỗi khi đóng WS trong unhandledRejection: ${e && e.message}`); }
        }
        logger.warn('⚠️ Unhandled rejection đã được ghi; giữ tiến trình chạy để scheduler xử lý.');
    } catch (e) {
        try { logger.error(`💥 Lỗi trong unhandledRejection handler: ${e && e.message}`); } catch (_) { }
    }
});

logger.info('Khởi động ứng dụng...');
run().catch(e => {
    try {
        logger.error(`Lỗi nghiêm trọng: ${e && e.message ? e.message : String(e)}`);
        // Đặt exitCode nhưng không gọi process.exit() ngay để cho phép cleanup/observer xử lý.
        process.exitCode = 1;
        setKeepRunning(false);
        setShutdownFlag(true);
        if (consoleFixes && consoleFixes.cleanup) {
            try { consoleFixes.cleanup(); } catch (cleanupErr) { logger.warn(`Cleanup lỗi: ${cleanupErr && cleanupErr.message}`); }
        }
        if (ws) {
            try { ws.close(false); } catch (closeErr) { logger.warn(`Lỗi khi đóng WS trong top-level catch: ${closeErr && closeErr.message}`); }
        }
        logger.warn('Đã đặt exitCode=1; giữ tiến trình chạy để hệ thống giám sát/pm2 có thể xử lý restart nếu cần.');
    } catch (handlerErr) {
        try { logger.error(`Lỗi trong top-level catch handler: ${handlerErr && handlerErr.message}`); } catch (_) { }
    }
});


module.exports = { runScheduledJob };