const http = require('http');
const port = process.env.MOCK_PORT || 9000;

const server = http.createServer((req, res) => {
    console.log(`[mock] HTTP ${req.method} ${req.url}`);
    res.writeHead(500, { 'Content-Type': 'text/html', 'Connection': 'close', 'Content-Length': '11' });
    res.end('Mock 500');
});

server.on('upgrade', (req, socket, head) => {
    console.log(`[mock] upgrade ${req.method || 'UPGRADE'} ${req.url}`);
    // Reply with an HTTP 500 on the socket to simulate server-side failure during handshake
    try {
        socket.write('HTTP/1.1 500 Internal Server Error\r\n');
        socket.write('Content-Type: text/html\r\n');
        socket.write('Content-Length: 11\r\n');
        socket.write('Connection: close\r\n');
        socket.write('\r\n');
        socket.write('Mock 500');
    } catch (e) {
        console.error('[mock] error writing response', e && e.message);
    } finally {
        try { socket.destroy(); } catch (_) {}
    }
});

server.listen(port, () => {
    console.log(`[mock] Mock 500 server listening on http://127.0.0.1:${port}`);
});

process.on('SIGINT', () => {
    console.log('[mock] shutting down');
    server.close(() => process.exit(0));
});
