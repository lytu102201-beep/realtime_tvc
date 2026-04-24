const { TradingViewWebSocket } = require('../services/tvc_service');

(async () => {
    console.log('[test] Starting handshake test (should see 5xx logs)');
    const ws = new TradingViewWebSocket();
    try {
        const ok = await ws.connect(2000);
        console.log('[test] connect returned:', ok);
    } catch (e) {
        console.error('[test] connect threw:', e && e.message);
    }
    // Give some time for handlers to log
    setTimeout(() => process.exit(0), 1500);
})();
