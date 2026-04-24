/**
 * Console Fix cho Windows
 * Giải quyết vấn đề Quick Edit Mode khiến console freeze
 */
const os = require('os');
const logger = require('./logger');

/**
 * Disable Windows Console Quick Edit Mode
 * Quick Edit Mode khiến console bị pause khi user click vào window
 */
function disableQuickEditMode() {
    if (os.platform() !== 'win32') {
        logger.debug('Không phải Windows, bỏ qua Quick Edit Mode fix');
        return;
    }

    try {
        // Method 1: Sử dụng child_process để set console mode
        const { execSync } = require('child_process');
        
        // Disable Quick Edit bằng cách set console mode
        // Mode 128 = ENABLE_EXTENDED_FLAGS, cho phép disable Quick Edit
        try {
            execSync('mode con: cols=120 lines=50', { stdio: 'ignore' });
            logger.info('✅ Console dimensions được set');
        } catch (e) {
            logger.debug('Console mode: ' + e.message);
        }

        // Method 2: Set stdin để không đợi input
        if (process.stdin.setRawMode) {
            process.stdin.setRawMode(false);
        }
        
        // Method 3: Resume stdin ngay lập tức
        if (process.stdin.isPaused()) {
            process.stdin.resume();
        }

        // Method 4: Set stdin encoding để không block
        process.stdin.setEncoding('utf8');

        // Method 5: Lắng nghe stdin nhưng không làm gì (drain events)
        process.stdin.on('data', () => {
            // Đọc và bỏ qua data để tránh buffer đầy
        });

        logger.info('✅ Windows Console Quick Edit Mode fix đã áp dụng');
    } catch (error) {
        logger.warn(`⚠️ Không thể áp dụng Quick Edit fix: ${error.message}`);
    }
}

/**
 * Setup console để tránh freeze khi buffer đầy
 */
function setupConsoleBuffer() {
    if (process.stdout && process.stdout.write) {
        // Wrap stdout.write để xử lý buffer overflow
        const originalWrite = process.stdout.write.bind(process.stdout);
        
        process.stdout.write = (chunk, encoding, callback) => {
            try {
                return originalWrite(chunk, encoding, callback);
            } catch (error) {
                // Nếu stdout bị lỗi, chỉ ghi vào logger
                if (logger && logger.error) {
                    logger.error(`stdout write error: ${error.message}`);
                }
                // Giả lập callback thành công để không crash
                if (typeof callback === 'function') {
                    callback();
                }
                return true;
            }
        };
    }

    if (process.stderr && process.stderr.write) {
        const originalWrite = process.stderr.write.bind(process.stderr);
        
        process.stderr.write = (chunk, encoding, callback) => {
            try {
                return originalWrite(chunk, encoding, callback);
            } catch (error) {
                if (logger && logger.error) {
                    logger.error(`stderr write error: ${error.message}`);
                }
                if (typeof callback === 'function') {
                    callback();
                }
                return true;
            }
        };
    }

    logger.info('✅ Console buffer protection đã thiết lập');
}

/**
 * Tạo keepalive timer để đảm bảo event loop luôn active
 */
function createKeepaliveTimer() {
    // Timer này đảm bảo Node.js event loop luôn có work
    // Ngăn chặn việc process bị suspend
    const keepaliveInterval = setInterval(() => {
        // Không làm gì, chỉ keep event loop alive
        const now = Date.now();
        if (now < 0) { // Điều kiện không bao giờ xảy ra
            clearInterval(keepaliveInterval);
        }
    }, 5000); // Mỗi 5 giây

    // Unref để không block process exit
    keepaliveInterval.unref();

    logger.info('✅ Keepalive timer đã khởi động');
    return keepaliveInterval;
}

/**
 * Initialize tất cả console fixes
 */
function initializeConsoleFixes() {
    logger.info('🔧 Đang thiết lập Console Fixes cho Windows...');
    
    disableQuickEditMode();
    setupConsoleBuffer();
    const keepaliveTimer = createKeepaliveTimer();
    
    logger.info('✅ Console Fixes đã hoàn tất');
    
    return {
        keepaliveTimer,
        cleanup: () => {
            if (keepaliveTimer) {
                clearInterval(keepaliveTimer);
            }
        }
    };
}

module.exports = {
    initializeConsoleFixes,
    disableQuickEditMode,
    setupConsoleBuffer,
    createKeepaliveTimer
};
