import { Hono } from 'hono';
import { upgradeWebSocket } from 'hono/cloudflare-workers';
import { connect } from 'cloudflare:sockets';

// --- Configuration ---
const UUID = 'cc0a38a0-8c24-44f8-b09d-bb3b1d3a94fd'; // Your UUID
// ----------------------

const app = new Hono();

// --- VLESS WebSocket Handler ---
const vlessWebSocketHandler = upgradeWebSocket((c) => {
  return {
    async onMessage(evt, ws) {
      try {
        // Parse VLESS header from first client packet
        const { valid, dest, buffer } = parseVlessHeader(evt.data);

        if (!valid) {
          console.error('Invalid UUID from client');
          ws.close(1008, 'Unauthorized');
          return;
        }

        const remoteSocket = await connectVless(ws, dest);

        // Send leftover (first payload after VLESS header) to remote
        if (buffer && buffer.length > 0) {
          await remoteSocket.write(buffer);
        }

        // Pipe Client → Remote
        ws.addEventListener('message', async (event) => {
          if (typeof event.data === 'string') {
            await remoteSocket.write(new TextEncoder().encode(event.data));
          } else {
            await remoteSocket.write(new Uint8Array(event.data));
          }
        });

        ws.addEventListener('close', () => remoteSocket.close());
        ws.addEventListener('error', () => remoteSocket.close());
      } catch (err) {
        console.error('Handler error:', err);
        ws.close(1011, 'Internal error');
      }
    },
    onClose: () => console.log('Client disconnected'),
    onError: (err) => console.error('WebSocket error:', err),
  };
});

// --- Routes ---
app.get('/', (c) => c.text('Hono VLESS worker is running.'));
app.all('/vless', vlessWebSocketHandler);
app.all('*', (c) => c.text('Not Found', 404));

// --- Helpers ---

// Parse the first packet for VLESS header and UUID
function parseVlessHeader(data: ArrayBuffer | string) {
  const buf =
    typeof data === 'string'
      ? new Uint8Array(new TextEncoder().encode(data))
      : new Uint8Array(data);

  if (buf.length < 36) {
    return { valid: false, dest: null, buffer: buf };
  }

  const version = buf[0];
  if (version !== 0) {
    return { valid: false, dest: null, buffer: buf };
  }

  const uuidBytes = buf.slice(1, 17);
  const uuid = [...uuidBytes]
    .map((b, i) =>
      [4, 6, 8, 10].includes(i)
        ? '-' + b.toString(16).padStart(2, '0')
        : b.toString(16).padStart(2, '0')
    )
    .join('');

  const valid = uuid === UUID;

  const addrType = buf[17];
  let offset = 18;
  let dest = { hostname: '', port: 443 };

  if (addrType === 1) {
    // IPv4
    dest.hostname = Array.from(buf.slice(offset, offset + 4)).join('.');
    offset += 4;
  } else if (addrType === 2) {
    // Domain
    const len = buf[offset];
    offset += 1;
    dest.hostname = new TextDecoder().decode(buf.slice(offset, offset + len));
    offset += len;
  } else if (addrType === 3) {
    // IPv6
    const parts = [];
    for (let i = 0; i < 8; i++) {
      parts.push(((buf[offset] << 8) | buf[offset + 1]).toString(16));
      offset += 2;
    }
    dest.hostname = parts.join(':');
  }

  dest.port = (buf[offset] << 8) | buf[offset + 1];
  offset += 2;

  const buffer = buf.slice(offset); // leftover data

  return { valid, dest, buffer };
}

// Establish TCP connection
async function connectVless(webSocket: WebSocket, dest: { hostname: string; port: number }) {
  console.log(`Connecting to ${dest.hostname}:${dest.port}`);

  const remoteSocket = await connect({
    hostname: dest.hostname,
    port: dest.port,
  });

  const reader = remoteSocket.readable.getReader();
  const writer = remoteSocket.writable.getWriter();

  // Remote → Client
  (async () => {
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value) webSocket.send(value);
      }
    } catch (err) {
      console.error('Remote read error:', err);
    } finally {
      webSocket.close();
      reader.releaseLock();
    }
  })();

  return {
    write: (data: Uint8Array) => writer.write(data),
    close: () => writer.close(),
  };
}

export default app;
