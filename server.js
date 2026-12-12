/**
 * ============================================================================
 * AYO Remote - Production WebRTC Signaling & Session Mediation Server
 * ============================================================================
 * - HTTP + Express static hosting for the Technician Web Dashboard (/public)
 * - WebSocket signaling server (ws) on the exact same port (Render/Railway/VPS ready)
 * - 9-digit Session ID room registry (e.g., 123-456-789 -> normalized 123456789)
 * - Full lifecycle: REGISTER, REQUEST_CONTROL, CONSENT_RESPONSE, OFFER, ANSWER,
 *   ICE_CANDIDATE, DISCONNECT, SESSION_ENDED_BY_USER, HEARTBEAT (PING/PONG)
 * ============================================================================
 */

'use strict';

const http = require('http');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

// ----------------------------------------------------------------------------
// Configuration
// ----------------------------------------------------------------------------
const PORT = parseInt(process.env.PORT || '3000', 10);
const HOST = process.env.HOST || '0.0.0.0';
const HEARTBEAT_INTERVAL_MS = 25_000;        // Protocol ping interval
const CONSENT_TIMEOUT_MS = 60_000;           // Max wait for client consent
const MAX_PAYLOAD_BYTES = 256 * 1024;        // 256 KB max signaling frame

/**
 * Builds the default global ICE servers list (Google STUN + OpenRelay public TURN).
 * Works immediately on 4G/5G/CGNAT worldwide with zero external configuration.
 * Optional private TURN_URL / TURN_USERNAME / TURN_CREDENTIAL env vars are prepended if set.
 */
function buildIceServers() {
  const servers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun2.l.google.com:19302' },
    { urls: 'stun:stun3.l.google.com:19302' },
    { urls: 'stun:openrelay.metered.ca:80' }
  ];

  // Optional custom/private TURN server from environment variables (takes priority if configured)
  const turnUrlRaw = (process.env.TURN_URL || '').trim();
  const turnUsername = (process.env.TURN_USERNAME || '').trim();
  const turnCredential = (process.env.TURN_CREDENTIAL || '').trim();

  if (turnUrlRaw) {
    const urls = turnUrlRaw
      .split(',')
      .map((u) => u.trim())
      .filter(Boolean);

    if (urls.length > 0) {
      const customTurn = { urls };
      if (turnUsername) customTurn.username = turnUsername;
      if (turnCredential) customTurn.credential = turnCredential;
      servers.push(customTurn);
    }
  }

  // Built-in public OpenRelay TURN servers (UDP/TCP 80 & 443) for zero-config 4G/5G NAT traversal
  servers.push(
    {
      urls: 'turn:openrelay.metered.ca:80',
      username: 'openrelayproject',
      credential: 'openrelayproject'
    },
    {
      urls: 'turn:openrelay.metered.ca:443',
      username: 'openrelayproject',
      credential: 'openrelayproject'
    },
    {
      urls: 'turn:openrelay.metered.ca:443?transport=tcp',
      username: 'openrelayproject',
      credential: 'openrelayproject'
    }
  );

  return servers;
}

// ----------------------------------------------------------------------------
// Helpers
// ----------------------------------------------------------------------------
function normalizeSessionId(raw) {
  if (typeof raw !== 'string' && typeof raw !== 'number') return null;
  const digits = String(raw).replace(/\D/g, '');
  return digits.length === 9 ? digits : null;
}

function formatSessionId(digits) {
  if (!digits || digits.length !== 9) return digits || '';
  return `${digits.slice(0, 3)}-${digits.slice(3, 6)}-${digits.slice(6, 9)}`;
}

function safeSend(ws, payload) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  try {
    ws.send(JSON.stringify(payload));
    return true;
  } catch (err) {
    log('WARN', `Failed to send message: ${err.message}`);
    return false;
  }
}

function log(level, message, meta = null) {
  const ts = new Date().toISOString();
  const extra = meta ? ` ${JSON.stringify(meta)}` : '';
  console.log(`[${ts}] [${level}] ${message}${extra}`);
}

// ----------------------------------------------------------------------------
// Room / Session Registry
// ----------------------------------------------------------------------------
/**
 * Map<sessionId (9 digits), Room>
 * Room = {
 *   sessionId: string,
 *   clientWs: WebSocket,
 *   deviceInfo: object,
 *   registeredAt: number,
 *   state: 'IDLE' | 'PENDING_CONSENT' | 'ACTIVE',
 *   technicianWs: WebSocket | null,
 *   technicianName: string | null,
 *   pendingRequestId: string | null,
 *   consentTimer: NodeJS.Timeout | null
 * }
 */
const rooms = new Map();

/**
 * Helper to clear any active consent timeout timer on a room.
 */
function clearConsentTimer(room) {
  if (room && room.consentTimer) {
    clearTimeout(room.consentTimer);
    room.consentTimer = null;
  }
}

/**
 * Resets the technician side of a room back to IDLE without disconnecting
 * the Android client from the signaling server.
 */
function resetRoomToIdle(room) {
  if (!room) return;
  clearConsentTimer(room);
  if (room.technicianWs) {
    room.technicianWs.boundSessionId = null;
  }
  room.technicianWs = null;
  room.technicianName = null;
  room.pendingRequestId = null;
  room.state = 'IDLE';
}

// ----------------------------------------------------------------------------
// Express App & HTTP Server
// ----------------------------------------------------------------------------
const app = express();
app.disable('x-powered-by');
app.use(express.json());

// Serve static files for Technician Web Dashboard
const publicDir = path.join(__dirname, 'public');
app.use(express.static(publicDir, {
  etag: true,
  maxAge: 0
}));

// Healthcheck endpoint for VPS / Render / Railway monitoring
app.get('/health', (_req, res) => {
  let activeSessions = 0;
  let pendingSessions = 0;
  for (const room of rooms.values()) {
    if (room.state === 'ACTIVE') activeSessions++;
    if (room.state === 'PENDING_CONSENT') pendingSessions++;
  }
  res.json({
    status: 'ok',
    service: 'ayo-remote-signaling',
    uptimeSeconds: Math.floor(process.uptime()),
    connectedDevices: rooms.size,
    activeSessions,
    pendingSessions,
    turnConfigured: true,
    customTurnConfigured: Boolean((process.env.TURN_URL || '').trim())
  });
});

// ICE configuration endpoint (STUN + optional TURN)
app.get('/api/ice-config', (_req, res) => {
  res.json({
    iceServers: buildIceServers()
  });
});

// Fallback root to Technician Dashboard
app.get('/', (_req, res) => {
  res.sendFile(path.join(publicDir, 'index.html'));
});

const server = http.createServer(app);

// ----------------------------------------------------------------------------
// WebSocket Signaling Server
// ----------------------------------------------------------------------------
const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES
});

wss.on('connection', (ws, req) => {
  const clientIp = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown')
    .toString()
    .split(',')[0]
    .trim();

  ws.connId = crypto.randomBytes(6).toString('hex');
  ws.role = null;             // 'CLIENT' | 'TECHNICIAN'
  ws.sessionId = null;        // For CLIENT: its own 9-digit session ID
  ws.boundSessionId = null;   // For TECHNICIAN: target client's 9-digit session ID
  ws.isAlive = true;

  log('INFO', `WebSocket connected`, { connId: ws.connId, ip: clientIp });

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (rawData) => {
    ws.isAlive = true;
    let msg;
    try {
      msg = JSON.parse(rawData.toString('utf8'));
    } catch {
      safeSend(ws, {
        type: 'ERROR',
        code: 'INVALID_JSON',
        message: 'Malformed JSON payload.'
      });
      return;
    }

    if (!msg || typeof msg.type !== 'string') {
      safeSend(ws, {
        type: 'ERROR',
        code: 'MISSING_TYPE',
        message: 'Message must include a string "type" field.'
      });
      return;
    }

    handleMessage(ws, msg);
  });

  ws.on('close', (code, reason) => {
    log('INFO', `WebSocket disconnected`, {
      connId: ws.connId,
      role: ws.role,
      code,
      reason: reason ? reason.toString('utf8') : ''
    });
    handleSocketDisconnect(ws);
  });

  ws.on('error', (err) => {
    log('WARN', `WebSocket error (${ws.connId}): ${err.message}`);
  });
});

// ----------------------------------------------------------------------------
// Message Dispatcher
// ----------------------------------------------------------------------------
function handleMessage(ws, msg) {
  switch (msg.type) {
    case 'PING':
      safeSend(ws, { type: 'PONG', ts: Date.now() });
      return;

    case 'REGISTER':
      handleRegisterClient(ws, msg);
      return;

    case 'REQUEST_CONTROL':
      handleRequestControl(ws, msg);
      return;

    case 'CANCEL_REQUEST':
      handleCancelRequest(ws);
      return;

    case 'CONSENT_RESPONSE':
      handleConsentResponse(ws, msg);
      return;

    case 'OFFER':
    case 'ANSWER':
    case 'ICE_CANDIDATE':
      handleWebRtcRelay(ws, msg);
      return;

    case 'DISCONNECT':
    case 'SESSION_ENDED_BY_USER':
    case 'SESSION_ENDED_BY_TECH':
      handleEndSession(ws, msg);
      return;

    default:
      safeSend(ws, {
        type: 'ERROR',
        code: 'UNKNOWN_TYPE',
        message: `Unsupported message type: ${msg.type}`
      });
  }
}

/**
 * Android client registers its 9-digit Session ID on startup or reconnect.
 */
function handleRegisterClient(ws, msg) {
  const sessionId = normalizeSessionId(msg.sessionId);
  if (!sessionId) {
    safeSend(ws, {
      type: 'ERROR',
      code: 'INVALID_SESSION_ID',
      message: 'Session ID must contain exactly 9 digits.'
    });
    return;
  }

  // If this socket previously held a different session ID, clean it up.
  if (ws.role === 'CLIENT' && ws.sessionId && ws.sessionId !== sessionId) {
    const prevRoom = rooms.get(ws.sessionId);
    if (prevRoom && prevRoom.clientWs === ws) {
      cleanupRoomOnClientLeave(prevRoom, 'CLIENT_REREGISTERED');
    }
  }

  // If an older stale socket is registered under the same Session ID, replace it cleanly.
  const existing = rooms.get(sessionId);
  if (existing && existing.clientWs !== ws) {
    log('INFO', `Replacing stale client socket for session ${formatSessionId(sessionId)}`);
    clearConsentTimer(existing);
    if (existing.technicianWs) {
      safeSend(existing.technicianWs, {
        type: 'DISCONNECT',
        reason: 'CLIENT_RECONNECTED',
        message: 'Client device reconnected. Please request control again.'
      });
      existing.technicianWs.boundSessionId = null;
    }
    try {
      existing.clientWs.sessionId = null;
      existing.clientWs.close(4001, 'Replaced by newer client connection');
    } catch {
      // Ignore close errors on dead socket
    }
    rooms.delete(sessionId);
  }

  const deviceInfo = {
    model: typeof msg.deviceInfo?.model === 'string' ? msg.deviceInfo.model.slice(0, 80) : 'Android Device',
    manufacturer: typeof msg.deviceInfo?.manufacturer === 'string' ? msg.deviceInfo.manufacturer.slice(0, 60) : '',
    androidVersion: typeof msg.deviceInfo?.androidVersion === 'string' ? msg.deviceInfo.androidVersion.slice(0, 32) : '',
    sdkInt: Number.isInteger(msg.deviceInfo?.sdkInt) ? msg.deviceInfo.sdkInt : null,
    accessibilityEnabled: Boolean(msg.deviceInfo?.accessibilityEnabled),
    overlayEnabled: Boolean(msg.deviceInfo?.overlayEnabled)
  };

  ws.role = 'CLIENT';
  ws.sessionId = sessionId;

  const existingSame = rooms.get(sessionId);
  if (existingSame && existingSame.clientWs === ws) {
    // Metadata refresh while already registered
    existingSame.deviceInfo = deviceInfo;
  } else {
    rooms.set(sessionId, {
      sessionId,
      clientWs: ws,
      deviceInfo,
      registeredAt: Date.now(),
      state: 'IDLE',
      technicianWs: null,
      technicianName: null,
      pendingRequestId: null,
      consentTimer: null
    });
  }

  log('INFO', `Client registered`, {
    sessionId: formatSessionId(sessionId),
    model: deviceInfo.model,
    android: deviceInfo.androidVersion
  });

  safeSend(ws, {
    type: 'REGISTERED',
    sessionId,
    formattedSessionId: formatSessionId(sessionId),
    iceServers: buildIceServers(),
    serverTime: Date.now()
  });
}

/**
 * Technician requests remote control of a target 9-digit Session ID.
 */
function handleRequestControl(ws, msg) {
  const sessionId = normalizeSessionId(msg.sessionId);
  if (!sessionId) {
    safeSend(ws, {
      type: 'ERROR',
      code: 'INVALID_SESSION_ID',
      message: 'يرجى إدخال معرّف صحيح مكوّن من 9 أرقام.'
    });
    return;
  }

  const room = rooms.get(sessionId);
  if (!room || room.clientWs.readyState !== WebSocket.OPEN) {
    safeSend(ws, {
      type: 'ERROR',
      code: 'DEVICE_NOT_FOUND',
      message: 'الجهاز غير متصل حالياً. تأكد من فتح تطبيق AYO Remote على هاتف العميل وصحة الرقم.'
    });
    return;
  }

  if (room.state !== 'IDLE') {
    safeSend(ws, {
      type: 'ERROR',
      code: 'DEVICE_BUSY',
      message: 'هذا الجهاز في جلسة دعم نشطة أو ينتظر موافقة طلب آخر حالياً.'
    });
    return;
  }

  // Detach technician from any previously bound room first
  if (ws.boundSessionId && ws.boundSessionId !== sessionId) {
    const oldRoom = rooms.get(ws.boundSessionId);
    if (oldRoom && oldRoom.technicianWs === ws) {
      safeSend(oldRoom.clientWs, {
        type: 'DISCONNECT',
        reason: 'TECHNICIAN_SWITCHED',
        message: 'Technician disconnected.'
      });
      resetRoomToIdle(oldRoom);
    }
  }

  const technicianName = (typeof msg.technicianName === 'string' && msg.technicianName.trim())
    ? msg.technicianName.trim().slice(0, 60)
    : 'الدعم الفني AYO';

  const requestId = crypto.randomBytes(8).toString('hex');

  ws.role = 'TECHNICIAN';
  ws.boundSessionId = sessionId;

  room.state = 'PENDING_CONSENT';
  room.technicianWs = ws;
  room.technicianName = technicianName;
  room.pendingRequestId = requestId;

  // Auto-expire unanswered request after 60 seconds
  clearConsentTimer(room);
  room.consentTimer = setTimeout(() => {
    if (room.state === 'PENDING_CONSENT' && room.pendingRequestId === requestId) {
      log('INFO', `Consent request timed out`, { sessionId: formatSessionId(sessionId) });
      safeSend(room.technicianWs, {
        type: 'CONSENT_TIMEOUT',
        sessionId,
        message: 'انتهت مهلة انتظار موافقة العميل (60 ثانية).'
      });
      safeSend(room.clientWs, {
        type: 'REQUEST_CANCELLED',
        requestId,
        reason: 'TIMEOUT'
      });
      resetRoomToIdle(room);
    }
  }, CONSENT_TIMEOUT_MS);

  log('INFO', `Control requested`, {
    sessionId: formatSessionId(sessionId),
    technician: technicianName,
    requestId
  });

  // Notify Technician we are waiting for user's one-tap consent
  safeSend(ws, {
    type: 'WAITING_FOR_CONSENT',
    sessionId,
    formattedSessionId: formatSessionId(sessionId),
    deviceInfo: room.deviceInfo,
    timeoutSeconds: Math.floor(CONSENT_TIMEOUT_MS / 1000)
  });

  // Push Incoming Control Request modal trigger to Android client
  safeSend(room.clientWs, {
    type: 'INCOMING_REQUEST',
    requestId,
    technicianName,
    requestedAt: Date.now()
  });
}

/**
 * Technician cancels a pending consent request before client responds.
 */
function handleCancelRequest(ws) {
  if (ws.role !== 'TECHNICIAN' || !ws.boundSessionId) return;
  const room = rooms.get(ws.boundSessionId);
  if (!room || room.technicianWs !== ws) return;

  if (room.state === 'PENDING_CONSENT') {
    safeSend(room.clientWs, {
      type: 'REQUEST_CANCELLED',
      requestId: room.pendingRequestId,
      reason: 'CANCELLED_BY_TECH'
    });
    resetRoomToIdle(room);
    safeSend(ws, {
      type: 'DISCONNECT',
      reason: 'CANCELLED_BY_TECH',
      message: 'تم إلغاء طلب الاتصال.'
    });
  }
}

/**
 * Android client responds to an incoming support request (Accept / Reject).
 */
function handleConsentResponse(ws, msg) {
  if (ws.role !== 'CLIENT' || !ws.sessionId) {
    safeSend(ws, {
      type: 'ERROR',
      code: 'NOT_REGISTERED',
      message: 'Client must register before responding to consent requests.'
    });
    return;
  }

  const room = rooms.get(ws.sessionId);
  if (!room || room.clientWs !== ws || room.state !== 'PENDING_CONSENT') {
    return;
  }

  clearConsentTimer(room);

  const accepted = Boolean(msg.accepted);
  const techWs = room.technicianWs;

  if (!techWs || techWs.readyState !== WebSocket.OPEN) {
    resetRoomToIdle(room);
    safeSend(ws, {
      type: 'DISCONNECT',
      reason: 'TECHNICIAN_GONE',
      message: 'Technician is no longer connected.'
    });
    return;
  }

  if (accepted) {
    room.state = 'ACTIVE';
    log('INFO', `Consent GRANTED`, { sessionId: formatSessionId(room.sessionId) });
    safeSend(techWs, {
      type: 'CONSENT_GRANTED',
      sessionId: room.sessionId,
      formattedSessionId: formatSessionId(room.sessionId),
      deviceInfo: room.deviceInfo,
      iceServers: buildIceServers()
    });
  } else {
    const reason = typeof msg.reason === 'string' ? msg.reason : 'REJECTED_BY_USER';
    log('INFO', `Consent DENIED`, { sessionId: formatSessionId(room.sessionId), reason });
    safeSend(techWs, {
      type: 'CONSENT_DENIED',
      sessionId: room.sessionId,
      reason,
      message: reason === 'SCREEN_CAPTURE_DENIED'
        ? 'رفض العميل إذن مشاركة الشاشة من نظام أندرويد.'
        : 'رفض العميل طلب الاتصال.'
    });
    resetRoomToIdle(room);
  }
}

/**
 * Relays WebRTC SDP Offer/Answer and ICE Candidates strictly between paired peers.
 */
function handleWebRtcRelay(ws, msg) {
  const sessionId = ws.role === 'CLIENT' ? ws.sessionId : ws.boundSessionId;
  if (!sessionId) {
    safeSend(ws, {
      type: 'ERROR',
      code: 'NO_ACTIVE_SESSION',
      message: 'Cannot relay WebRTC signaling without an active session.'
    });
    return;
  }

  const room = rooms.get(sessionId);
  if (!room || room.state !== 'ACTIVE') {
    safeSend(ws, {
      type: 'ERROR',
      code: 'SESSION_NOT_ACTIVE',
      message: 'Session is not in ACTIVE state.'
    });
    return;
  }

  const targetWs = ws === room.clientWs ? room.technicianWs : room.clientWs;
  if (!targetWs || targetWs.readyState !== WebSocket.OPEN) {
    safeSend(ws, {
      type: 'DISCONNECT',
      reason: 'PEER_DISCONNECTED',
      message: 'The remote peer is no longer connected.'
    });
    resetRoomToIdle(room);
    return;
  }

  if (msg.type === 'OFFER' || msg.type === 'ANSWER') {
    safeSend(targetWs, {
      type: msg.type,
      sdp: msg.sdp,
      sessionId: room.sessionId
    });
  } else if (msg.type === 'ICE_CANDIDATE') {
    safeSend(targetWs, {
      type: 'ICE_CANDIDATE',
      candidate: msg.candidate,
      sessionId: room.sessionId
    });
  }
}

/**
 * Clean session termination initiated by either the Android user (Kill-Switch)
 * or the Technician dashboard.
 */
function handleEndSession(ws, msg) {
  const sessionId = ws.role === 'CLIENT' ? ws.sessionId : ws.boundSessionId;
  if (!sessionId) return;

  const room = rooms.get(sessionId);
  if (!room) return;

  const isClient = ws === room.clientWs;
  const isTech = ws === room.technicianWs;
  if (!isClient && !isTech) return;

  const peerWs = isClient ? room.technicianWs : room.clientWs;
  const eventType = (isClient && msg.type === 'SESSION_ENDED_BY_USER')
    ? 'SESSION_ENDED_BY_USER'
    : 'DISCONNECT';

  const reason = msg.reason || (isClient ? 'SESSION_ENDED_BY_USER' : 'SESSION_ENDED_BY_TECH');

  log('INFO', `Session ended`, {
    sessionId: formatSessionId(sessionId),
    by: isClient ? 'CLIENT' : 'TECHNICIAN',
    reason
  });

  if (peerWs && peerWs.readyState === WebSocket.OPEN) {
    safeSend(peerWs, {
      type: eventType,
      sessionId,
      reason,
      message: isClient
        ? 'قام العميل بإنهاء جلسة الدعم الفني من هاتفه.'
        : 'قام الفني بإنهاء جلسة الدعم الفني.'
    });
  }

  resetRoomToIdle(room);
}

/**
 * Handles abrupt WebSocket disconnection (network drop, app closed, tab closed).
 */
function handleSocketDisconnect(ws) {
  if (ws.role === 'CLIENT' && ws.sessionId) {
    const room = rooms.get(ws.sessionId);
    if (room && room.clientWs === ws) {
      cleanupRoomOnClientLeave(room, 'CLIENT_OFFLINE');
    }
  } else if (ws.role === 'TECHNICIAN' && ws.boundSessionId) {
    const room = rooms.get(ws.boundSessionId);
    if (room && room.technicianWs === ws) {
      if (room.state === 'PENDING_CONSENT') {
        safeSend(room.clientWs, {
          type: 'REQUEST_CANCELLED',
          requestId: room.pendingRequestId,
          reason: 'TECHNICIAN_DISCONNECTED'
        });
      } else if (room.state === 'ACTIVE') {
        safeSend(room.clientWs, {
          type: 'DISCONNECT',
          reason: 'TECHNICIAN_DISCONNECTED',
          message: 'انقطع اتصال الفني بالخادم.'
        });
      }
      resetRoomToIdle(room);
    }
  }
}

function cleanupRoomOnClientLeave(room, reason) {
  clearConsentTimer(room);
  if (room.technicianWs && room.technicianWs.readyState === WebSocket.OPEN) {
    safeSend(room.technicianWs, {
      type: 'DISCONNECT',
      sessionId: room.sessionId,
      reason,
      message: 'انقطع اتصال هاتف العميل بالخادم.'
    });
    room.technicianWs.boundSessionId = null;
  }
  rooms.delete(room.sessionId);
}

// ----------------------------------------------------------------------------
// WebSocket Heartbeat (Dead Peer Detection for Mobile 4G/5G & NATs)
// ----------------------------------------------------------------------------
const heartbeatTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      log('WARN', `Terminating unresponsive socket`, { connId: ws.connId, role: ws.role });
      return ws.terminate();
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {
      ws.terminate();
    }
  });
}, HEARTBEAT_INTERVAL_MS);

wss.on('close', () => {
  clearInterval(heartbeatTimer);
});

// ----------------------------------------------------------------------------
// Server Startup & Graceful Shutdown
// ----------------------------------------------------------------------------
server.listen(PORT, HOST, () => {
  log('INFO', `AYO Remote Signaling Server listening on http://${HOST}:${PORT}`);
  log('INFO', `Technician Dashboard ready at http://localhost:${PORT}/`);
  log('INFO', `Built-in STUN + OpenRelay TURN active (custom TURN override: ${Boolean((process.env.TURN_URL || '').trim())})`);
});

function shutdown(signal) {
  log('INFO', `Received ${signal}, shutting down gracefully...`);
  clearInterval(heartbeatTimer);
  wss.clients.forEach((ws) => {
    try {
      safeSend(ws, { type: 'DISCONNECT', reason: 'SERVER_SHUTDOWN', message: 'Server restarting.' });
      ws.close(1001, 'Server shutting down');
    } catch {
      // Ignore
    }
  });
  server.close(() => {
    log('INFO', 'HTTP/WebSocket server closed.');
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
