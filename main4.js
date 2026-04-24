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
const { log } = require('console');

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

// Read STOP_MODE env
const STOP_MODE = process.env.STOP_MODE || 'immediate'; // 'immediate' or 'wait_next'
logger.info(`🔧 STOP_MODE: ${STOP_MODE}`);

function checkServerStatus() {
    return new Promise((resolve) => {
        const req = https.request({
            hostname: 'www.tradingview.com',
            port: 443,
            path: '/',
            method: 'HEAD',
            timeout: 1000, // Giảm từ 2000ms xuống 1000ms để nhanh hơn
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
    let hasLoggedFirstData = false;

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

                    // Giữ nguyên logic
                    Object.entries(wsInstance.symbolToChart).forEach(([key, value]) => {
                        if (value[0] === chartId) {
                            const parts = key.split(':');
                            [symbol, timeframe] = [key, parts[parts.length - 1]];
                        }
                    });

                    // Debug: Log nếu không tìm thấy symbol
                    if (symbol === 'Unknown') {
                        logger.debug(`Unknown symbol for chartId: ${chartId}, available chartIds: ${Object.values(wsInstance.symbolToChart).map(v => v[0]).join(', ')}`);
                        continue; // Skip processing unknown symbols
                    }

                    if (messageType === 'du') {
                        if (!hasLoggedFirstData) {
                            logger.info(`⏰ Nhận data đầu tiên từ TradingView: ${moment.utc().format('HH:mm:ss,SSS')}`);
                            hasLoggedFirstData = true;
                        }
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
                                        timestampMs: closedCandle.timestampMs,
                                    }];

                                    try {

                                        await Promise.all([
                                            tradingService.handleOlvcReplaceCloseCandleToDbSession(candleDf, symbol, timeframe),
                                            tradingService.handlePutCandleToRedis(candleDf, symbol, timeframe)
                                        ]);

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

async function main(duration = 3600) {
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


        //Lọc symbols theo thời gian hiện tại
        function getTimeframes(currentTime = new Date()) {
            let currentMinute = currentTime.getUTCMinutes();
            if (currentTime.getUTCSeconds() > 0 || currentTime.getUTCMilliseconds() > 0) currentMinute += 1;
            const timeMapping = {
                5: [5], 10: [5, 10], 15: [5, 15, 45], 20: [5, 10, 20], 25: [5],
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
        logger.info(`📊 Timeframes hợp lệ cho khối này: ${validTimeframes.join(', ')} | Symbols được lọc: ${filteredSymbols.length}/${configuredSymbols.length}`);

        //Lọc symbols theo thời gian hiện tại
        // function getTimeframes(currentTime = new Date()) {
        //     let currentMinute = currentTime.getUTCMinutes();
        //     if (currentTime.getUTCSeconds() > 0 || currentTime.getUTCMilliseconds() > 0) currentMinute += 1;
        //     const timeMapping = {
        //         5: [5], 10: [5, 10], 15: [5, 15], 20: [5, 10, 20], 25: [5],
        //         30: [5, 10, 15, 30, 45], 35: [5], 40: [5, 10, 20],
        //         45: [5, 15, 45], 50: [5, 10], 55: [5], 60: [5, 10, 15, 20, 30, 45, 60]
        //     };
        //     let next5min = Math.floor((currentMinute + 4) / 5) * 5;
        //     if (next5min > 60) next5min = 60;
        //     return timeMapping[next5min] || [5];
        // }

        // const currentTime = new Date();
        // const validTimeframes = getTimeframes(currentTime);
        // const filteredSymbols = configuredSymbols.filter(([sym, tf]) => validTimeframes.includes(parseInt(tf)));
        // logger.info(`📊 Timeframes hợp lệ cho khối này: ${validTimeframes.join(', ')} | Symbols được lọc: ${filteredSymbols.length}/${configuredSymbols.length}`);

        //const filteredSymbols = configuredSymbols;
        // Bước 2: Tải token và kiểm tra server song song
        logger.info('🔑 Bước 2: Tải token...');
        logger.info('🔍 Bước 2.5: Kiểm tra trạng thái server...');

        const isPackaged = process.pkg !== undefined;
        const csvPath = isPackaged
            ? path.join(path.dirname(process.execPath), '..', 'gen_token', 'websocket_tokens.csv')
            : path.join(__dirname, 'nodeapp', 'websocket_tokens.csv');

        logger.info(`📂 Tìm CSV tại: ${csvPath}`);
        if (!fs.existsSync(csvPath)) {
            throw new Error(`Không tìm thấy CSV: ${csvPath}`);
        }

        // Chạy song song: load token và check server
        const [results, serverOk] = await Promise.all([
            new Promise((resolve, reject) => {
                const data = [];
                fs.createReadStream(csvPath)
                    .pipe(csvParser())
                    .on('data', row => data.push(row))
                    .on('end', () => resolve(data))
                    .on('error', reject);
            }),
            checkServerStatus()
        ]);

        if (!results.length || !results[results.length - 1].token) {
            throw new Error('Định dạng CSV không hợp lệ');
        }

        const authToken = results[results.length - 1].token;
        ws.storeAuthToken(authToken);
        ws.authCookies = Buffer.from(results[results.length - 1].cookies, 'base64').toString('utf-8');
        logger.info('✅ Bước 2: Tải token thành công');

        if (!serverOk) {
            throw new Error('Server TradingView không khả dụng, bỏ qua job này');
        }
        logger.info('✅ Server TradingView khả dụng');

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
        ws.storeSymbols(filteredSymbols);
        setupMessageHandler(ws);
        // Reset metrics cho cycle này để tổng kết cuối cycle
        if (typeof ws.resetMetrics === 'function') {
            ws.resetMetrics();
        }

        let setupSuccess = true;
        try {
            await ws.sendAuthToken(ws.authToken);
            // Cách 1: Setup symbols tuần tự chậm lại
            for (let i = 0; i < filteredSymbols.length; i++) {
                const [symbol, timeframe, currency] = filteredSymbols[i];
                if (!ws.keepRunning || getShutdownFlag()) break;
                const [success] = await ws.setupSymbol(symbol, timeframe, currency);
                if (!success) setupSuccess = false;
                if (i < filteredSymbols.length - 1) await new Promise(r => setTimeout(r, 100));
            }
            // Cách 2: Chạy setup symbols parallel để tăng tốc
            // const setupPromises = filteredSymbols.map(async ([symbol, timeframe, currency]) => {
            //     if (!ws.keepRunning || getShutdownFlag()) return [false];
            //     return await ws.setupSymbol(symbol, timeframe, currency);
            // });
            // const results = await Promise.all(setupPromises);
            // setupSuccess = results.every(([success]) => success);
            ///////////////////////////////////////////////////////////////////
        } catch (e) {
            logger.error(`❌ Lỗi thiết lập: ${e.message}`);
            setupSuccess = false;
        }

        if (!setupSuccess) {
            logger.error('⚠️ Một số symbol thiết lập thất bại, tiếp tục với lịch trình tiếp theo');
        }

        // Chờ đủ thời gian để sync với lịch trình tiếp theo
        const startTime = Date.now() / 1000;

        // Lưu symbols hiện tại để cập nhật động
        let currentFilteredSymbols = [...filteredSymbols];
        let currentValidTimeframes = [...validTimeframes];

        // Giám sát kết nối đơn giản (không trigger restart theo callback)
        ws.monitorConnection();

        // Giám sát kết nối đơn giản (không trigger restart theo callback)
        ws.monitorConnection();

        logger.info('🚀 WebSocket đang chạy...');
        logger.info('='.repeat(80));
        logger.info('📡 TradingView WebSocket Hoạt động');
        logger.info('🛑 Nhấn Ctrl+C để dừng');
        logger.info('='.repeat(80));

        let dataReceived = false;
        while (ws.keepRunning && !getShutdownFlag() && (Date.now() / 1000 - startTime < duration)) {
            await new Promise(r => setTimeout(r, 1000));
            // Kiểm tra dừng tại phút 2 hoặc 32 UTC chính xác
            const now = new Date();
            const currentMinute = now.getUTCMinutes();
            const currentSecond = now.getUTCSeconds();
            if ((currentMinute === 2 || currentMinute === 32) && currentSecond === 0) {
                logger.info(`🛑 Dừng job chính xác tại phút ${currentMinute}:00 UTC`);
                if (STOP_MODE === 'wait_next') {
                    logger.info('🚪 Exit clean for supervisor to handle next schedule');
                    process.exit(0);
                } else {
                    break;
                }
            }

            // Cập nhật symbols động ở phút thứ 4 giây 45 của mỗi khung 5 phút
            if (now.getUTCSeconds() === 45 && now.getUTCMinutes() % 5 === 4) {
                const newValidTimeframes = getTimeframes(now);
                if (JSON.stringify(newValidTimeframes) !== JSON.stringify(currentValidTimeframes)) {
                    const newFilteredSymbols = configuredSymbols.filter(([sym, tf]) => newValidTimeframes.includes(parseInt(tf)));

                    // Tìm symbols cần thêm
                    const toAdd = newFilteredSymbols.filter(ns => !currentFilteredSymbols.some(cs => cs[0] === ns[0] && cs[1] === ns[1]));
                    // Tìm symbols cần xóa
                    const toRemove = currentFilteredSymbols.filter(cs => !newFilteredSymbols.some(ns => ns[0] === cs[0] && ns[1] === cs[1]));

                    // Thêm symbols mới
                    for (const [symbol, timeframe, currency] of toAdd) {
                        if (!ws.keepRunning || getShutdownFlag()) break;
                        const [success] = await ws.setupSymbol(symbol, timeframe, currency);
                        if (success) {
                            logger.info(`➕ Đã thêm symbol ${symbol} (${timeframe}m)`);
                        } else {
                            logger.warn(`❌ Thêm thất bại ${symbol} (${timeframe}m)`);
                        }
                        await new Promise(r => setTimeout(r, 100));
                    }
                    // danh sach symbols hiện tại                   
                    logger.info(`🔄 Danh sách symbols và khung thời gian hiện tại: ${newFilteredSymbols.map(([sym, tf]) => `${sym}:${tf}`).join(', ')}`);

                    // Xóa symbols cũ
                    for (const [symbol, timeframe, currency] of toRemove) {
                        const key = `${symbol}:${timeframe}`;
                        const [chartId, tf, seriesKey] = ws.symbolToChart[key] || [];
                        if (chartId && seriesKey) {
                            const success = await ws.removeSetup(symbol, chartId, timeframe, seriesKey);
                            if (success) {
                                logger.info(`➖ Đã xóa symbol ${symbol} (${timeframe}m)`);
                            } else {
                                logger.warn(`❌ Xóa thất bại ${symbol} (${timeframe}m)`);
                            }
                        }
                        await new Promise(r => setTimeout(r, 100));
                    }
                    // danh sách symbols đã xóa
                    logger.info(`🔄 Danh sách symbols và khung thời gian đã xóa: ${toRemove.map(([sym, tf]) => `${sym}:${tf}`).join(', ')}`);

                    // Cập nhật danh sách hiện tại
                    currentFilteredSymbols = [...newFilteredSymbols];
                    currentValidTimeframes = [...newValidTimeframes];
                    logger.info(`🔄 Đã cập nhật symbols động: ${currentFilteredSymbols.length} active, timeframes: ${newValidTimeframes.join(', ')}`);
                }
            }

            // Kiểm tra và log khi nhận data (nhưng không tắt sớm)
            const hasData = Object.values(state).some(s => s.update_count > 0);
            if (hasData && !dataReceived) {
                dataReceived = true;
                logger.info('✅ Đã nhận data, tiếp tục chạy đến hết thời gian...');
            }
            // Log định kỳ
            if (Math.floor(Date.now() / 1000 - startTime) % 10 === 0) {
                logger.debug(`⏰ WebSocket running: ${Math.floor(Date.now() / 1000 - startTime)}s`);
            }
        }

    } catch (e) {
        logger.error(`💥 Lỗi chính: ${e.message}`);
        throw e;
    } finally {
        // Tổng kết cycle
        // (ĐÃ GỠ) Bỏ phần tổng kết cycle nâng cao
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

async function runScheduledJob(duration = 3600) {
    logger.info('🚀 Bắt đầu công việc theo lịch...');
    try {
        await main(duration);
        logger.info('✅ Hoàn thành công việc theo lịch');
        return true;
    } catch (e) {
        logger.error(`❌ Công việc thất bại: ${e && e.message ? e.message : String(e)}`);
        // Nếu là lỗi kết nối WebSocket, thử lại ngay
        if (e.message && e.message.includes('Kết nối WebSocket thất bại')) {
            return 'retry_immediately';
        }
        return false;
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
    let isFirstRun = true; // Flag để chạy ngay lần đầu tiên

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
                    const duration = 3600;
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

                // Tính nextTrigger dựa trên khung 30 phút
                const now = new Date();
                const minute = now.getUTCMinutes();
                const second = now.getUTCSeconds();
                let nextTrigger;

                if (minute < 4 || (minute === 4 && second < 45)) {
                    nextTrigger = new Date(now);
                    nextTrigger.setUTCMinutes(4, 45, 0);
                } else if (minute < 34 || (minute === 34 && second < 45)) {
                    nextTrigger = new Date(now);
                    nextTrigger.setUTCMinutes(34, 45, 0);
                } else {
                    nextTrigger = new Date(now);
                    nextTrigger.setUTCHours(now.getUTCHours() + 1, 4, 45, 0);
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
                const duration = 3600;
                const result = await runScheduledJob(duration);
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