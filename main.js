const path = require('path');
const os = require('os');
const fs = require('fs');
const { EventEmitter } = require('events');
const csvParser = require('csv-parser');
const dotenv = require('dotenv');
const tradingService = require('./services/trading_service');
const logger = require('./utils/logger');
const moment = require('moment-timezone');
const { TradingViewWebSocket, getShutdownFlag, setShutdownFlag, getKeepRunning, setKeepRunning } = require('./services/tvc_service');
const { initializeConsoleFixes } = require('./utils/console_fix');

// ⚠️ CRITICAL FIX: Initialize console fixes NGAY LẬP TỨC
const consoleFixes = initializeConsoleFixes();

const state = require('./utils/defaultdict')(() => ({
    last_realtime_candle: null,
    last_realtime_ts: null,
    current_candle_index: null,
    last_closed_ts: null,
    update_count: 0,
}));

dotenv.config();
let realtimeConfig = null;
let ws = null;
const shutdownEvent = new EventEmitter();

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

async function setupMessageHandler(wsInstance) {
    let consecutiveErrors = 0;
    const maxConsecutiveErrors = 10;

    const handler = async (res) => {
        try {
            res = res.toString();
            if (!res || !res.trim()) return;
            consecutiveErrors = 0;
            wsInstance.lastMessageTime = Date.now() / 1000;

            if (res.includes('~h~')) {
                const heartbeatMsg = wsInstance.extractHeartbeat(res);
                if (heartbeatMsg) {
                    logger.debug('💓 Nhận và phản hồi heartbeat');
                    await wsInstance.send(heartbeatMsg);
                    return;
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

                    // Giữ nguyên logic của bạn
                    Object.entries(wsInstance.symbolToChart).forEach(([key, value]) => {
                        if (value[0] === chartId) {
                            const parts = key.split(':');
                            [symbol, timeframe] = [key, parts[parts.length - 1]];
                        }
                    });

                    if (messageType === 'du') {
                        const processedData = wsInstance.processRawData(data, symbol, timeframe, chartId, 'REALTIME');
                        if (!processedData?.length) continue;

                        const realtimeDf = processedData;
                        const latestRealtime = realtimeDf[realtimeDf.length - 1];
                        if (!latestRealtime?.timestamp) continue;

                        const key = `${symbol}:${timeframe}`;
                        const currentState = state[key];

                        const newCandleTs = latestRealtime.timestamp;
                        const newCandleIndex = latestRealtime.index || 0;
                        let newCandleDt, newCandleMin;

                        try {
                            newCandleDt = new Date(newCandleTs.replace(',', '.'));
                            if (isNaN(newCandleDt.getTime())) throw new Error(`Timestamp không hợp lệ: ${newCandleTs}`);
                            newCandleMin = new Date(newCandleDt.setSeconds(0, 0));
                        } catch (e) {
                            logger.error(`❌ Timestamp không hợp lệ cho ${symbol}: ${e.message}`);
                            continue;
                        }

                        if (currentState.last_realtime_candle?.length) {
                            const closedCandle = currentState.last_realtime_candle[currentState.last_realtime_candle.length - 1];
                            if (closedCandle?.timestamp) {
                                let closedCandleDt, closedCandleMin;
                                try {
                                    closedCandleDt = new Date(closedCandle.timestamp.replace(',', '.'));
                                    if (isNaN(closedCandleDt.getTime())) throw new Error(`Timestamp đóng không hợp lệ`);
                                    closedCandleMin = new Date(closedCandleDt.setSeconds(0, 0));
                                } catch (e) {
                                    currentState.last_realtime_candle = null;
                                    continue;
                                }

                                if (newCandleMin > closedCandleMin && closedCandle.timestamp !== currentState.last_closed_ts) {
                                    currentState.update_count += 1;
                                    const updateCount = currentState.update_count;
                                    const getTimeCurrent = moment.utc().format('YYYY-MM-DD HH:mm:ss,SSS');
                                    logger.info(`⏰ Thời gian lấy nến close: ${getTimeCurrent}`);

                                    const candleDf = [{
                                        date_time: closedCandle.timestamp,
                                        open: closedCandle.open,
                                        high: closedCandle.high,
                                        low: closedCandle.low,
                                        close: closedCandle.close,
                                        volume: closedCandle.volume,
                                    }];

                                    try {
                                        await tradingService.handleOlvcReplaceCloseCandleToDbSession(candleDf, symbol, timeframe);
                                        const candleType = `🔄 UPDATE #${updateCount} CLOSED CANDLE`;
                                        logger.info('\n' + '='.repeat(80));
                                        logger.info(`${candleType} - ${symbol} (${timeframe})`);
                                        logger.info(`⏰ Time: ${closedCandle.timestamp}`);
                                        logger.info(`📈 O: ${closedCandle.open.toFixed(4)} H: ${closedCandle.high.toFixed(4)}`);
                                        logger.info(`📉 L: ${closedCandle.low.toFixed(4)} C: ${closedCandle.close.toFixed(4)}`);
                                        logger.info(`📦 Volume: ${closedCandle.volume}`);
                                        logger.info('='.repeat(80) + '\n');
                                        logger.info(`✅ Lưu nến đóng cho ${symbol}`);
                                        currentState.last_closed_ts = closedCandle.timestamp;
                                    } catch (e) {
                                        logger.error(`❌ Lỗi khi lưu nến: ${e.message}`);
                                    }
                                }
                            }
                        }

                        currentState.last_realtime_candle = realtimeDf;
                        currentState.last_realtime_ts = newCandleTs;
                        currentState.current_candle_index = newCandleIndex;
                    }
                } catch (e) {
                    consecutiveErrors++;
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
}

async function main() {
    try {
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
        if (symbolConfig.length) {
            symbolConfig.forEach(symbol => {
                if (!symbol.includes(':')) return;
                const [provider, sym, currency] = symbol.split(':');
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    configuredSymbols.push([(provider + ':' + sym), tfCall, currency]);
                });
            });
        } else {
            let rawSymbols = await tradingService.getAssetsList();
            rawSymbols = rawSymbols.map(s => s[0] ? [s[0].replace(/&/g, 'AND')] : null).filter(Boolean);
            rawSymbols.forEach(s => {
                const symbol = s[0].split(':')[0] + ':' + s[0].split(':')[1];
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    const currency = s[0].split(':')[4] || '';
                    configuredSymbols.push([symbol, tfCall, currency]);
                });
            });
        }

        function getTimeframes(currentTime = new Date()) {
            let currentMinute = currentTime.getUTCMinutes();
            if (currentTime.getUTCSeconds() > 0 || currentTime.getUTCMilliseconds() > 0) currentMinute += 1;
            const timeMapping = {
                5: [5], 10: [5, 10], 15: [5, 15], 20: [5, 10, 20], 25: [5],
                30: [5, 10, 15, 30, 45], 35: [5], 40: [5, 10, 20],
                45: [5, 15, 45], 50: [5, 10], 55: [5], 60: [5, 10, 15, 20, 30, 45, 60]
            };
            let next5min = Math.floor((currentMinute + 4) / 5) * 5;
            if (next5min > 60) next5min = 60;
            return timeMapping[next5min] || [5];
        }

        const currentTime = new Date();
        const validTimeframes = getTimeframes(currentTime);
        const filteredSymbols = configuredSymbols.filter(([sym, tf]) => validTimeframes.includes(parseInt(tf)));
        console.log('filteredSymbols', filteredSymbols)
        // Bước 2: Tải token
        logger.info('🔑 Bước 2: Tải token...');
        const isPackaged = process.pkg !== undefined;
        const csvPath = isPackaged
            ? path.join(path.dirname(process.execPath), '..', 'gen_token', 'websocket_tokens.csv')
            : path.join(__dirname, 'nodeapp', 'websocket_tokens.csv');

        logger.info(`📂 Tìm CSV tại: ${csvPath}`);
        if (!fs.existsSync(csvPath)) {
            throw new Error(`Không tìm thấy CSV: ${csvPath}`);
        }

        const results = await new Promise((resolve, reject) => {
            const data = [];
            fs.createReadStream(csvPath)
                .pipe(csvParser())
                .on('data', row => data.push(row))
                .on('end', () => resolve(data))
                .on('error', reject);
        });

        if (!results.length || !results[results.length - 1].token) {
            throw new Error('Định dạng CSV không hợp lệ');
        }

        const authToken = results[results.length - 1].token;
        ws.storeAuthToken(authToken);
        ws.authCookies = Buffer.from(results[results.length - 1].cookies, 'base64').toString('utf-8');
        logger.info('✅ Bước 2: Tải token thành công');

        // Bước 3: Kết nối WebSocket
        logger.info('📡 Bước 3: Kết nối WebSocket...');
        setShutdownFlag(false);

        const maxConnectRetries = 2;
        let connected = false;
        for (let attempt = 0; attempt < maxConnectRetries; attempt++) {
            if (await ws.connect()) {
                connected = true;
                break;
            }
            logger.error(`❌ Thử kết nối lần ${attempt + 1} thất bại`);
            if (attempt < maxConnectRetries - 1) {
                await new Promise(r => setTimeout(r, 1000 * Math.pow(2, attempt)));
            }
        }

        if (!connected) throw new Error('Kết nối WebSocket thất bại');

        // Bước 4: Thiết lập symbols
        logger.info('📤 Bước 4: Thiết lập biểu tượng...');
        ws.storeSymbols(filteredSymbols);
        setupMessageHandler(ws);

        let setupSuccess = true;
        try {
            await ws.sendAuthToken(ws.authToken);
            for (let i = 0; i < filteredSymbols.length; i++) {
                const [symbol, timeframe, currency] = filteredSymbols[i];
                if (!ws.keepRunning || getShutdownFlag()) break;
                const [success] = await ws.setupSymbol(symbol, timeframe, currency);
                if (!success) setupSuccess = false;
                if (i < filteredSymbols.length - 1) await new Promise(r => setTimeout(r, 100));
            }
        } catch (e) {
            logger.error(`❌ Lỗi thiết lập: ${e.message}`);
            setupSuccess = false;
        }

        if (!setupSuccess) {
            logger.error('⚠️ Một số symbol thiết lập thất bại, tiếp tục với lịch trình tiếp theo');
        }

        ws.monitorConnection(runScheduledJob);

        logger.info('🚀 WebSocket đang chạy...');
        logger.info('='.repeat(80));
        logger.info('📡 TradingView WebSocket Hoạt động');
        logger.info('🛑 Nhấn Ctrl+C để dừng');
        logger.info('='.repeat(80));

        const startTime = Date.now() / 1000;
        while (ws.keepRunning && !getShutdownFlag() && (Date.now() / 1000 - startTime < 60)) {
            await new Promise(r => setTimeout(r, 1000));
            // ⚠️ FIX: Log định kỳ để đảm bảo chương trình không bị đóng băng
            if (Math.floor(Date.now() / 1000 - startTime) % 10 === 0) {
                logger.debug(`⏰ WebSocket running: ${Math.floor(Date.now() / 1000 - startTime)}s`);
            }
        }

    } catch (e) {
        logger.error(`💥 Lỗi chính: ${e.message}`);
        throw e;
    } finally {
        if (ws) await ws.close(false);
    }
}

async function runScheduledJob() {
    logger.info('🚀 Bắt đầu công việc theo lịch...');
    try {
        await main();
        return true;
    } catch (e) {
        logger.error(`❌ Công việc thất bại: ${e.message}`);
        return false;
    }
}

async function run() {
    logger.info('Khởi động lịch trình...');
    const maxConsecutiveFailures = 3;
    let consecutiveFailures = 0;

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
                const now = new Date();
                const minute = now.getUTCMinutes();
                const current5minBlock = Math.floor(minute / 5) * 5;
                let nextTriggerMinute = current5minBlock + 4;
                let nextTrigger, secondsToWait;

                if (consecutiveFailures > 0 && consecutiveFailures < maxConsecutiveFailures) {
                    secondsToWait = 10.0;
                    nextTrigger = new Date(now.getTime() + secondsToWait * 1000);
                } else {
                    if (nextTriggerMinute > 59) {
                        nextTriggerMinute = 4;
                        nextTrigger = new Date(now);
                        nextTrigger.setUTCHours(now.getUTCHours() + 1, nextTriggerMinute, 45, 0);
                    } else {
                        nextTrigger = new Date(now);
                        nextTrigger.setUTCMinutes(nextTriggerMinute, 45, 0);
                    }
                    if (now > nextTrigger) nextTrigger.setUTCMinutes(nextTrigger.getUTCMinutes() + 5);
                    secondsToWait = (nextTrigger - now) / 1000;
                }

                logger.info(`⏰ Công việc tiếp theo: ${moment.utc(nextTrigger).format('HH:mm:ss')} UTC (${secondsToWait.toFixed(1)}s)`);

                // ⚠️ FIX: Chia nhỏ timeout thành nhiều interval nhỏ để log định kỳ
                const sleepInterval = 10000; // 10 giây
                const totalSleepMs = secondsToWait * 1000;
                let sleptMs = 0;

                while (sleptMs < totalSleepMs && getKeepRunning() && !getShutdownFlag()) {
                    const remainingMs = Math.min(sleepInterval, totalSleepMs - sleptMs);
                    await new Promise(resolve => setTimeout(resolve, remainingMs));
                    sleptMs += remainingMs;

                    // Log mỗi 60 giây
                    if (sleptMs % 60000 < sleepInterval) {
                        const remainingSec = Math.floor((totalSleepMs - sleptMs) / 1000);
                        logger.debug(`⏳ Chờ job tiếp theo: ${remainingSec}s`);
                    }
                }

                if (!getKeepRunning() || getShutdownFlag()) break;

                const success = await runScheduledJob();
                if (success) {
                    consecutiveFailures = 0;
                } else {
                    consecutiveFailures++;
                    if (consecutiveFailures >= maxConsecutiveFailures) {
                        logger.error('❌ Đạt tối đa số lần thất bại liên tiếp, chờ lịch trình tiếp theo');
                        consecutiveFailures = 0; // Reset để tiếp tục lịch trình
                    }
                }
            } catch (e) {
                consecutiveFailures++;
                logger.error(`❌ Lỗi lịch trình: ${e.message}`);
                if (consecutiveFailures >= maxConsecutiveFailures) {
                    logger.error('❌ Đạt tối đa số lần thất bại liên tiếp, chờ lịch trình tiếp theo');
                    consecutiveFailures = 0; // Reset để tiếp tục lịch trình
                }
                await new Promise(resolve => setTimeout(resolve, 10000));
            }
        }
    } finally {
        clearInterval(keepaliveInterval);
        logger.info('🛑 Scheduler loop đã dừng');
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

process.on('uncaughtException', async (error) => {
    logger.error(`💥 Lỗi không bắt được: ${error.message}`);
    setKeepRunning(false);
    setShutdownFlag(true);
    if (consoleFixes && consoleFixes.cleanup) {
        consoleFixes.cleanup();
    }
    if (ws) await ws.close(false);
    process.exit(1);
});

logger.info('Khởi động ứng dụng...');
run().catch(e => {
    logger.error(`Lỗi nghiêm trọng: ${e.message}`);
    setKeepRunning(false);
    setShutdownFlag(true);
    if (consoleFixes && consoleFixes.cleanup) {
        consoleFixes.cleanup();
    }
    if (ws) ws.close(false);
    process.exit(1);
});


module.exports = { runScheduledJob };

