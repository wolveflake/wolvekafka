// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

'use strict';

const assert = require('node:assert/strict');
const { after, before, test } = require('node:test');
const { server, SUCCESS, FAILED } = require('./server.js');

let base;
before(() => new Promise((resolve) => {
  server.listen(0, '127.0.0.1', () => {
    base = `http://127.0.0.1:${server.address().port}`;
    resolve();
  });
}));
after(() => server.close());

const message = (value, offset = '0') => ({
  topic: 'orders', partition: 0, offset, headers: [], key: '', value: Buffer.from(value).toString('base64'), encoding: 0,
});
const post = (body) => fetch(`${base}/`, { method: 'POST', body });

test('returns one status per message, in order', async () => {
  const res = await post(JSON.stringify({ messages: [
    message('{"order_id":"1"}', '9007199254740993'), message('not json'), message('[1]'),
    message(Buffer.from([0x22, 0xff, 0x22])), message('{"order_id":"2"}'),
  ] }));
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { messages: [
    { status: SUCCESS }, { status: FAILED }, { status: FAILED }, { status: FAILED }, { status: SUCCESS },
  ] });
});

test('accepts an empty batch', async () => {
  assert.deepEqual(await (await post('{}')).json(), { messages: [] });
});

test('rejects a body that is not JSON', async () => {
  assert.equal((await post('nope')).status, 400);
});

test('serves /health', async () => {
  const res = await fetch(`${base}/health`);
  assert.equal(res.status, 200);
  assert.equal(await res.text(), 'OK');
});
