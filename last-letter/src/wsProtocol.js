/**
 * Minimal, strict, zero-dependency RFC 6455 WebSocket server helper for Node.js.
 *
 * Supports:
 * - HTTP Upgrade handshake
 * - Masked client frames (7-bit, 16-bit, and 64-bit payload lengths)
 * - Fragmented text frames (continuation opcode 0x0)
 * - Ping / Pong / Close control frames
 * - Payload size guard (default 64 KiB)
 */

import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_PAYLOAD_BYTES = 64 * 1024;

export const WS_OPEN = 1;
export const WS_CLOSING = 2;
export const WS_CLOSED = 3;

function encodeFrame(opcode, payloadBuf) {
  const payload = Buffer.isBuffer(payloadBuf) ? payloadBuf : Buffer.from(payloadBuf || '');
  const len = payload.length;
  let header;

  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }

  return Buffer.concat([header, payload]);
}

export class WsConnection extends EventEmitter {
  /**
   * @param {import('node:net').Socket} socket
   * @param {Buffer} [initialHead]
   */
  constructor(socket, initialHead) {
    super();
    this.socket = socket;
    this.readyState = WS_OPEN;
    this._buffer = initialHead && initialHead.length > 0 ? Buffer.from(initialHead) : Buffer.alloc(0);
    this._fragments = [];
    this._fragmentOpcode = null;
    this._fragmentBytes = 0;

    socket.setNoDelay(true);

    socket.on('data', (chunk) => {
      this._onData(chunk);
    });

    socket.on('error', () => {
      this._markClosed(1006);
    });

    socket.on('close', () => {
      this._markClosed(1006);
    });

    if (this._buffer.length > 0) {
      this._drainFrames();
    }
  }

  send(text) {
    if (this.readyState !== WS_OPEN) return false;
    const frame = encodeFrame(0x1, Buffer.from(String(text), 'utf8'));
    try {
      this.socket.write(frame);
      return true;
    } catch {
      this._markClosed(1006);
      return false;
    }
  }

  sendJson(obj) {
    return this.send(JSON.stringify(obj));
  }

  ping(payload = '') {
    if (this.readyState !== WS_OPEN) return false;
    try {
      this.socket.write(encodeFrame(0x9, Buffer.from(payload)));
      return true;
    } catch {
      this._markClosed(1006);
      return false;
    }
  }

  close(code = 1000, reason = '') {
    if (this.readyState === WS_CLOSED) return;
    this.readyState = WS_CLOSING;
    const reasonBuf = Buffer.from(reason, 'utf8').subarray(0, 123);
    const payload = Buffer.allocUnsafe(2 + reasonBuf.length);
    payload.writeUInt16BE(code, 0);
    reasonBuf.copy(payload, 2);
    try {
      this.socket.end(encodeFrame(0x8, payload));
    } catch {
      // Ignore write-after-end
    }
    this._markClosed(code);
  }

  _markClosed(code) {
    if (this.readyState === WS_CLOSED) return;
    this.readyState = WS_CLOSED;
    this.emit('close', code);
  }

  _onData(chunk) {
    if (this.readyState === WS_CLOSED) return;
    this._buffer = this._buffer.length === 0 ? chunk : Buffer.concat([this._buffer, chunk]);
    this._drainFrames();
  }

  _drainFrames() {
    while (this._buffer.length >= 2 && this.readyState === WS_OPEN) {
      const b0 = this._buffer[0];
      const b1 = this._buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      // Client-to-server frames MUST be masked per RFC 6455 section 5.1.
      if (!masked) {
        this.close(1002, 'Client frames must be masked');
        return;
      }

      if (payloadLen === 126) {
        if (this._buffer.length < 4) return;
        payloadLen = this._buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (this._buffer.length < 10) return;
        const bigLen = this._buffer.readBigUInt64BE(2);
        if (bigLen > BigInt(MAX_PAYLOAD_BYTES)) {
          this.close(1009, 'Payload too large');
          return;
        }
        payloadLen = Number(bigLen);
        offset = 10;
      }

      if (payloadLen > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Payload too large');
        return;
      }

      const frameSize = offset + 4 + payloadLen;
      if (this._buffer.length < frameSize) return;

      const maskKey = this._buffer.subarray(offset, offset + 4);
      const maskedPayload = this._buffer.subarray(offset + 4, frameSize);
      const payload = Buffer.allocUnsafe(payloadLen);
      for (let i = 0; i < payloadLen; i++) {
        payload[i] = maskedPayload[i] ^ maskKey[i & 3];
      }

      this._buffer = this._buffer.subarray(frameSize);
      this._handleFrame(fin, opcode, payload);
    }
  }

  _handleFrame(fin, opcode, payload) {
    // Control frames
    if (opcode === 0x8) {
      const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1000;
      this.close(code);
      return;
    }
    if (opcode === 0x9) {
      // Ping -> Pong
      try {
        this.socket.write(encodeFrame(0xa, payload));
      } catch {
        this._markClosed(1006);
      }
      return;
    }
    if (opcode === 0xa) {
      this.emit('pong');
      return;
    }

    // Data frames (text 0x1, binary 0x2, continuation 0x0)
    if (opcode === 0x1 || opcode === 0x2) {
      if (fin) {
        if (opcode === 0x1) {
          this.emit('message', payload.toString('utf8'));
        }
        return;
      }
      this._fragmentOpcode = opcode;
      this._fragments = [payload];
      this._fragmentBytes = payload.length;
      return;
    }

    if (opcode === 0x0 && this._fragmentOpcode !== null) {
      this._fragmentBytes += payload.length;
      if (this._fragmentBytes > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Message too large');
        return;
      }
      this._fragments.push(payload);
      if (fin) {
        const full = Buffer.concat(this._fragments);
        const origOpcode = this._fragmentOpcode;
        this._fragments = [];
        this._fragmentOpcode = null;
        this._fragmentBytes = 0;
        if (origOpcode === 0x1) {
          this.emit('message', full.toString('utf8'));
        }
      }
      return;
    }

    this.close(1002, 'Unsupported frame opcode');
  }
}

/**
 * Upgrade an incoming Node HTTP request to a WsConnection.
 * Returns null if headers are invalid.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:net').Socket} socket
 * @param {Buffer} head
 * @returns {WsConnection | null}
 */
export function acceptWebSocket(req, socket, head) {
  const upgrade = String(req.headers.upgrade || '').toLowerCase();
  const key = req.headers['sec-websocket-key'];
  const version = req.headers['sec-websocket-version'];

  if (upgrade !== 'websocket' || !key || version !== '13') {
    socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return null;
  }

  const accept = crypto.createHash('sha1').update(`${key}${WS_GUID}`).digest('base64');
  const headers = [
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    `Sec-WebSocket-Accept: ${accept}`,
    '',
    '',
  ].join('\r\n');

  socket.write(headers);
  return new WsConnection(socket, head);
}
