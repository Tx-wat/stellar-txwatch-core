#!/usr/bin/env node
/**
 * Example TxWatch webhook receiver (Node.js).
 *
 * Signature contract:
 *   - `X-TxWatch-Signature` is an HMAC-SHA256 over the *uncompressed* UTF-8 JSON
 *     request body, hex-encoded.
 *   - When `Content-Encoding: gzip` is present, the raw request body must be
 *     gunzipped *before* the HMAC is computed. Verifying the compressed bytes
 *     will always fail.
 *
 * Usage:
 *   TXWATCH_WEBHOOK_SECRET=test-api-key node server.js
 *
 * Environment:
 *   PORT                    (default: 3000)
 *   TXWATCH_WEBHOOK_SECRET  shared secret used to sign webhooks (required)
 */

'use strict';

const http = require('http');
const crypto = require('crypto');
const zlib = require('zlib');

const PORT = Number(process.env.PORT || 3000);
const SECRET = process.env.TXWATCH_WEBHOOK_SECRET || '';

if (!SECRET) {
  console.error('TXWATCH_WEBHOOK_SECRET must be set');
  process.exit(1);
}

/**
 * Compute the expected signature over the uncompressed body bytes.
 *
 * @param {Buffer} body uncompressed UTF-8 JSON body
 * @returns {string} hex-encoded HMAC-SHA256
 */
function computeSignature(body) {
  return crypto.createHmac('sha256', SECRET).update(body).digest('hex');
}

/**
 * Timing-safe comparison of two hex-encoded signatures.
 *
 * @param {string} provided signature from the X-TxWatch-Signature header
 * @param {string} expected signature computed over the uncompressed body
 * @returns {boolean}
 */
function signaturesMatch(provided, expected) {
  if (typeof provided !== 'string' || typeof expected !== 'string') {
    return false;
  }
  const providedBuf = Buffer.from(provided.trim().toLowerCase(), 'utf8');
  const expectedBuf = Buffer.from(expected.toLowerCase(), 'utf8');
  if (providedBuf.length !== expectedBuf.length) {
    return false;
  }
  return crypto.timingSafeEqual(providedBuf, expectedBuf);
}

/**
 * Decompress the raw request body when Content-Encoding: gzip is set.
 * Returns the uncompressed bytes, which are the bytes covered by the HMAC.
 *
 * @param {Buffer} rawBody raw request body as received on the wire
 * @param {string|undefined} contentEncoding value of the Content-Encoding header
 * @returns {Buffer} uncompressed body
 */
function decompressBody(rawBody, contentEncoding) {
  const encoding = (contentEncoding || '').trim().toLowerCase();
  if (encoding === 'gzip' || encoding === 'x-gzip') {
    return zlib.gunzipSync(rawBody);
  }
  if (encoding === '' || encoding === 'identity') {
    return rawBody;
  }
  throw new Error(`Unsupported Content-Encoding: ${contentEncoding}`);
}

/**
 * Read the full request body into a Buffer.
 *
 * @param {http.IncomingMessage} req
 * @returns {Promise<Buffer>}
 */
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  if (req.method !== 'POST' || req.url !== '/webhook') {
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'not found' }));
    return;
  }

  let rawBody;
  try {
    rawBody = await readBody(req);
  } catch (err) {
    res.writeHead(400, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'failed to read body' }));
    return;
  }

  // 1. Decompress first: the signature covers the uncompressed body.
  let body;
  try {
    body = decompressBody(rawBody, req.headers['content-encoding']);
  } catch (err) {
    res.writeHead(400, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: err.message }));
    return;
  }

  // 2. Verify the HMAC over the uncompressed bytes.
  const providedSignature = req.headers['x-txwatch-signature'];
  const expectedSignature = computeSignature(body);
  if (!signaturesMatch(providedSignature, expectedSignature)) {
    res.writeHead(401, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'invalid signature' }));
    return;
  }

  // 3. Only after verification succeeds, parse the JSON payload.
  let payload;
  try {
    payload = JSON.parse(body.toString('utf8'));
  } catch (err) {
    res.writeHead(400, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'invalid JSON' }));
    return;
  }

  console.log('Verified webhook:', JSON.stringify(payload));

  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ received: true }));
});

server.listen(PORT, () => {
  console.log(`TxWatch webhook receiver listening on http://localhost:${PORT}/webhook`);
});