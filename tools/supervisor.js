#!/usr/bin/env node
const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');
require('dotenv').config();

// Simple supervisor wrapper
// Usage:
//  node supervisor.js [path/to/target.exe] [arg1 arg2 ...]
// or set env SUPERVISE_TARGET and SUPERVISE_ARGS
// By default the supervisor will look for the built EXE under `../dist/realtime/`.

// When packaged via pkg, prefer resolving the default target relative to the packaged executable
const pkgExecParent = (process && process.pkg) ? path.dirname(process.execPath) : null;
const DEFAULT_TARGET = process.env.SUPERVISE_TARGET || (pkgExecParent ? path.join(pkgExecParent, 'realtime.exe') : path.join(__dirname, '..', 'dist', 'realtime', 'realtime.exe'));
const ARGS = (process.env.SUPERVISE_ARGS && process.env.SUPERVISE_ARGS.split(' ')) || process.argv.slice(2).slice(1);
let TARGET = process.env.SUPERVISE_TARGET || process.argv[2] || DEFAULT_TARGET;
// Default working dir is the dist/realtime folder next to the repo root (where the exe lives)
const DEFAULT_CWD = path.join(__dirname, '..', 'dist', 'realtime');
let CWD = process.env.SUPERVISE_CWD || (path.dirname(TARGET) !== '.' ? path.dirname(TARGET) : DEFAULT_CWD) || process.cwd();

// Chính sách mới: luôn restart ngay lập tức khi child dừng (bỏ giới hạn/chờ backoff)

// ===== Logging to file (supervisor.log) =====
// Yêu cầu: khi build và chạy, file supervisor.log phải nằm cùng thư mục với supervisor.exe
// -> Nếu chạy dưới pkg (exe), dùng path.dirname(process.execPath)
// -> Nếu chạy bằng node, mặc định ghi cùng thư mục với TARGET (exe được giám sát), có thể override bằng SUPERVISE_LOG_DIR
const RUNTIME_DIR = (process && process.pkg) ? path.dirname(process.execPath)
    : (process.env.SUPERVISE_LOG_DIR || (path.dirname(TARGET) !== '.' ? path.dirname(TARGET) : path.join(__dirname, '..', 'dist', 'realtime')));
const LOG_DIR = RUNTIME_DIR;
try { fs.mkdirSync(LOG_DIR, { recursive: true }); } catch (_) {}
const LOG_PATH = path.join(LOG_DIR, 'supervisor.log');
let logStream = null;
try { logStream = fs.createWriteStream(LOG_PATH, { flags: 'a' }); } catch (_) {}

function isoTs() { return new Date().toISOString(); }
function fileLog(level, message) {
    try {
        if (logStream) logStream.write(`${isoTs()} [${level}] ${message}\n`);
    } catch (_) { /* noop */ }
}

// Mirror console.* to file as well (keep original console for stdout)
const _origConsole = { log: console.log, warn: console.warn, error: console.error };
console.log = (...args) => { _origConsole.log(...args); fileLog('INFO', args.map(a => String(a)).join(' ')); };
console.warn = (...args) => { _origConsole.warn(...args); fileLog('WARN', args.map(a => String(a)).join(' ')); };
console.error = (...args) => { _origConsole.error(...args); fileLog('ERROR', args.map(a => String(a)).join(' ')); };

// STOP_MODE removed: always restart immediately on child exit

let child = null;
let restarting = false;
let restartCount = 0; // chỉ để log thống kê, không giới hạn
let spawnTimer = null; // tránh lên lịch spawn chồng chéo
let spawnAttempts = 0; // đếm số lần spawn lỗi liên tiếp (để backoff)

function now() { return Date.now(); }

// Compute next 5-minute UTC boundary at second 7
function calculateNextTrigger() {
    const now = new Date();
    const minute = now.getUTCMinutes();
    const second = now.getUTCSeconds();

    // Tổng số giây đã trôi qua trong giờ hiện tại
    const elapsed = minute * 60 + second;
    // Mỗi block 5 phút = 300 giây. Lấy block kế tiếp (luôn lớn hơn hiện tại)
    const nextBlockIndex = Math.floor(elapsed / 300) + 1;
    let nextTotalSeconds = nextBlockIndex * 300; // giây tính từ đầu giờ

    let nextHour = now.getUTCHours();
    if (nextTotalSeconds >= 3600) {
        // sang giờ mới
        nextHour += 1;
        nextTotalSeconds -= 3600;
    }

    const nextMinute = Math.floor(nextTotalSeconds / 60);
    const nextTrigger = new Date(now);
    nextTrigger.setUTCHours(nextHour, nextMinute, 7, 0); // chạy lúc :07 giây

    return nextTrigger;
}

function safePrefixOutput(prefix, chunk) {
    const lines = String(chunk).split(/\r?\n/);
    for (let i = 0; i < lines.length; i++) {
        if (!lines[i]) continue;
        const line = `${prefix} ${lines[i]}`;
        process.stdout.write(line + '\n');
        // Không ghi child stdout/stderr vào supervisor.log để file chỉ chứa log của supervisor
    }
}

function scheduleSpawn(delayMs, reason) {
    if (spawnTimer) {
        // đã có lịch, bỏ qua để tránh đúp
        return;
    }
    restarting = true;
    const msg = reason ? ` (reason=${reason})` : '';
    console.log(`[supervisor] Next start in ${delayMs}ms${msg}`);
    spawnTimer = setTimeout(() => {
        spawnTimer = null;
        restarting = false;
        spawnChild();
    }, delayMs);
}

function spawnChild() {
    const spawnArgs = ARGS || [];
    console.log(`[supervisor] Spawning target: ${TARGET} ${spawnArgs.join(' ')} (cwd=${CWD})`);
    try {
        child = spawn(TARGET, spawnArgs, {
            cwd: CWD,
            env: Object.assign({}, process.env),
            stdio: ['ignore', 'pipe', 'pipe']
        });
    } catch (err) {
        const code = (err && (err.code || err.errno)) || 'UNKNOWN';
        console.error(`[supervisor] spawn() failed: ${err && err.message}`);
        // Backoff thông minh cho lỗi spawn, đặc biệt EBUSY (file đang bị lock bởi Windows/AV/copy)
        spawnAttempts++;
        const base = code === 'EBUSY' ? 1200 : 1000; // EBUSY bắt đầu lâu hơn một chút
        const factor = code === 'EBUSY' ? 1.7 : 1.4;
        let delay = Math.min(Math.round(base * Math.pow(factor, Math.max(0, spawnAttempts - 1))), 30000); // tối đa 30s
        const hint = code === 'EBUSY'
            ? 'Có thể file .exe đang bị lock (Windows Defender/SmartScreen/đang copy hoặc vẫn đang chạy). '
            : 'Kiểm tra đường dẫn, quyền chạy hoặc tiến trình nền.';
        console.log(`[supervisor] Lên lịch thử lại sau ${delay}ms (spawnAttempts=${spawnAttempts}, code=${code}). ${hint}`);
        scheduleSpawn(delay, `spawn-${code}`);
        return;
    }

    const startedAt = now();
    spawnAttempts = 0; // reset sau khi spawn thành công

    const prefix = `[child:${child.pid}]`;
    if (child.stdout) child.stdout.on('data', d => safePrefixOutput(prefix, d));
    if (child.stderr) child.stderr.on('data', d => safePrefixOutput(prefix + ' ERR', d));

    child.on('exit', (code, signal) => {
        const duration = now() - startedAt;
        restartCount++;
        console.warn(`[supervisor] child exited pid=${child.pid} code=${code} signal=${signal} ran=${duration}ms | total restarts=${restartCount}`);
        child = null;
        // Phân biệt chính sách theo exit code: 1 chờ 3s, 100 restart tức thì, mặc định tức thì
        const codeNum = typeof code === 'number' ? code : (code != null ? Number(code) : null);
        let delay = 0;
        if (codeNum === 1) {
            delay = 3000;
            console.log('[supervisor] Policy: exit code 1 -> restart after 3000ms');
        } else if (codeNum === 100) {
            delay = 0;
            console.log('[supervisor] Policy: exit code 100 -> restart immediately');
        } else {
            delay = 0;
            console.log('[supervisor] Policy: default -> restart immediately');
        }
        // Dùng scheduleSpawn để tránh đúp khi trước đó đã có lịch từ lỗi spawn
        scheduleSpawn(delay, `exit-${code}`);
    });

    child.on('error', (err) => {
        console.error(`[supervisor] child process error: ${err && err.message}`);
    });
}

// Auto-recover: không thoát supervisor khi có lỗi không bắt
process.on('uncaughtException', (err) => {
    try {
        console.error('[supervisor] uncaughtException:', err && (err.stack || err.message || err));
    } catch (_) {}
    // Nếu child đã chết và chưa lên lịch spawn, thử spawn lại sau 1s
    if (!child && !spawnTimer) {
        scheduleSpawn(1000, 'uncaughtException');
    }
    // Không process.exit: tiếp tục chạy supervisor
});

process.on('unhandledRejection', (reason) => {
    try {
        const msg = reason && (reason.stack || reason.message || String(reason));
        console.error('[supervisor] unhandledRejection:', msg);
    } catch (_) {}
    if (!child && !spawnTimer) {
        scheduleSpawn(1000, 'unhandledRejection');
    }
});

// scheduleRestart không còn dùng (backoff bị loại bỏ)

// Forward signals to child and exit after a timeout
function setupSignalHandlers() {
    const forward = (sig) => {
        console.log(`[supervisor] Received ${sig}, forwarding to child and shutting down`);
        try {
            if (child && !child.killed) {
                try { child.kill(sig); } catch (_) {}
            }
        } catch (e) {
            console.warn('[supervisor] error forwarding signal:', e && e.message);
        }
        // Wait up to 5s for child to exit, then exit
        const WAIT = 5000;
        const t = setTimeout(() => {
            console.log('[supervisor] child did not exit in time, exiting supervisor');
            process.exit(0);
        }, WAIT);
        // if child exits early, clear timer
        if (!child) {
            clearTimeout(t);
            process.exit(0);
        } else {
            child.once('exit', () => { clearTimeout(t); process.exit(0); });
        }
    };

    process.on('SIGINT', () => forward('SIGINT'));
    process.on('SIGTERM', () => forward('SIGTERM'));
}

function findExeInDir(dir) {
    try {
        const files = fs.readdirSync(dir);
        for (const f of files) {
            const low = f.toLowerCase();
            if (low.endsWith('.exe') && (low.includes('realtime') || low.includes('tradingview') || low.includes('realtimeapp'))) {
                return path.join(dir, f);
            }
        }
    } catch (e) {
        // ignore
    }
    return null;
}

function ensureTargetExists() {
    try {
        // runtimeBase: when running as a packaged exe (pkg) __dirname is inside the snapshot
        // use process.execPath parent instead so we search relative to the real executable location
        const runtimeBase = (process && process.pkg) ? path.dirname(process.execPath) : __dirname;

        // Resolve TARGET to absolute path if relative
        if (!path.isAbsolute(TARGET)) {
            // try relative to process.cwd(), then relative to runtimeBase
            let tryPath = path.resolve(process.cwd(), TARGET);
            if (fs.existsSync(tryPath)) {
                TARGET = tryPath;
            } else {
                tryPath = path.resolve(runtimeBase, '..', TARGET);
                if (fs.existsSync(tryPath)) TARGET = tryPath;
            }
        }

        if (fs.existsSync(TARGET)) {
            CWD = process.env.SUPERVISE_CWD || path.dirname(TARGET);
            return;
        }

    // If target not found, check runtimeBase itself (useful when Supervisor.exe sits next to realtime.exe)
    let found = findExeInDir(runtimeBase);
    if (found) { TARGET = found; CWD = path.dirname(found); console.log(`[supervisor] Auto-discovered target in runtime dir: ${TARGET}`); return; }

    // If target still not found, attempt to locate in ancestor dist/realtime directories starting from runtimeBase
    let cur = runtimeBase;
        const root = path.parse(cur).root;
        while (true) {
            const candidate = path.join(cur, 'dist', 'realtime');
            const alt = path.join(cur, 'dist');
            let found = null;
            if (fs.existsSync(candidate)) found = findExeInDir(candidate);
            if (!found && fs.existsSync(alt)) found = findExeInDir(alt);
            if (found) {
                TARGET = found;
                CWD = path.dirname(found);
                console.log(`[supervisor] Auto-discovered target: ${TARGET}`);
                return;
            }
            if (cur === root) break;
            cur = path.dirname(cur);
        }

        // As a last resort, scan runtimeBase parent for any exe matching pattern
        const repoRoot = path.resolve(runtimeBase, '..');
        const distPath = path.join(repoRoot, 'dist', 'realtime');
        if (fs.existsSync(distPath)) {
            const found = findExeInDir(distPath);
            if (found) { TARGET = found; CWD = path.dirname(found); console.log(`[supervisor] Found target in repo dist: ${TARGET}`); return; }
        }

        console.error(`[supervisor] Target not found: ${TARGET}`);
        process.exit(2);
    } catch (e) {
        console.error(`[supervisor] Error checking target: ${e && e.message}`);
        process.exit(3);
    }
}

// Entry
ensureTargetExists();
setupSignalHandlers();
spawnChild();
