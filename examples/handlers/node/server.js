// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

'use strict';

const http = require('node:http');

// Always send an explicit status: WKS reads a missing one as RETRY.
const RETRY = 0;
const FAILED = 1;
const SUCCESS = 2;

// Invalid UTF-8 is rejected instead of being replaced with U+FFFD.
const utf8 = new TextDecoder('utf-8', { fatal: true });

// Put your business logic here; return SUCCESS, RETRY, or FAILED.
function processOrder(order, record) {
  // record.offset is a string, because a Kafka offset can exceed what a
  // JavaScript number holds exactly.
  console.log(`processing ${record.topic}[${record.partition}]@${record.offset} key=${record.key}`, order);
  return SUCCESS;
}

function processMessage(message) {
  let order;
  try {
    order = JSON.parse(utf8.decode(Buffer.from(message.value ?? '', 'base64')));
  } catch {
    return { status: FAILED };
  }
  if (order === null || typeof order !== 'object' || Array.isArray(order)) {
    return { status: FAILED };
  }
  const key = Buffer.from(message.key ?? '', 'base64').toString('utf8');
  return { status: processOrder(order, { ...message, key }) };
}

function send(res, code, body, type = 'text/plain') {
  res.writeHead(code, { 'Content-Type': type, 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}

async function handle(req, res) {
  if (req.method === 'GET' && req.url === '/health') {
    return send(res, 200, 'OK');
  }
  if (req.method !== 'POST' || req.url !== '/') {
    return send(res, 404, 'not found');
  }
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(chunk);
  }
  let batch;
  try {
    batch = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    return send(res, 400, 'request body is not JSON');
  }
  // One result per message, in the same order.
  const messages = (batch?.messages ?? []).map(processMessage);
  send(res, 200, JSON.stringify({ messages }), 'application/json');
}

const server = http.createServer((req, res) => {
  handle(req, res).catch((err) => {
    console.error(err);
    // WKS retries the whole batch after a 5xx response.
    if (!res.headersSent) send(res, 500, 'internal error');
  });
});

if (require.main === module) {
  server.listen(8081, () => console.log('listening on :8081'));
}

module.exports = { server, SUCCESS, FAILED, RETRY };
