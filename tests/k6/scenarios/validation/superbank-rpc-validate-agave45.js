// SPDX-License-Identifier: AGPL-3.0-only
// Requires a populated target context; optionally checks a pinned Agave reference.
import http from 'k6/http';
import { check, fail } from 'k6';

export const options = { vus: 1, iterations: 1, thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'] } };
const target = __ENV.RPC_URL || 'http://localhost:8899';
const reference = __ENV.REFERENCE_RPC_URL;
const rewardAddress = __ENV.INFLATION_REWARD_ADDRESS;
const future = Number.MAX_SAFE_INTEGER;

function rpc(endpoint, method, params) {
  const response = http.post(endpoint, JSON.stringify({ jsonrpc: '2.0', id: 45, method, params }), {
    headers: { 'Content-Type': 'application/json' }, timeout: '15s',
  });
  if (!check(response, { 'HTTP 200': (r) => r.status === 200 })) fail('RPC HTTP failure');
  let body;
  try { body = response.json(); } catch (_) {
    check(response, { 'JSON body': () => false });
    fail('Invalid JSON');
  }
  if (!check(body, { 'JSON-RPC envelope': (b) => b?.jsonrpc === '2.0' && b.id === 45 })) fail('Invalid envelope');
  return body;
}

export function setup() {
  if (!reference) return;
  const body = rpc(reference, 'getVersion', []);
  if (!check(body, { 'Agave 4.5 reference': (b) => String(b.result?.['solana-core']).startsWith('4.5.') })) {
    fail('Reference must report solana-core 4.5.x');
  }
}

function minimumError(endpoint, method, params) {
  const body = rpc(endpoint, method, params);
  check(body, {
    'minimum context error': (b) => b.error?.code === -32016,
    'minimum context message': (b) => b.error?.message === 'Minimum context slot has not been reached',
    'context below requested minimum': (b) => Number.isSafeInteger(b.error?.data?.contextSlot) && b.error.data.contextSlot < future,
    'no result on error': (b) => !('result' in b),
  });
}

export default function () {
  for (const endpoint of reference ? [target, reference] : [target]) {
    const tip = rpc(endpoint, 'getSlot', [{ commitment: 'finalized' }]).result;
    if (!check(tip, { 'finalized tip': (slot) => Number.isSafeInteger(slot) && slot > 0 })) fail('No finalized tip');
    // A recent start keeps a validator reference on its local ledger.
    for (const config of [{ minContextSlot: future }, { commitment: 'finalized', minContextSlot: future }]) {
      minimumError(endpoint, 'getBlocks', [tip, tip, config]);
      minimumError(endpoint, 'getBlocksWithLimit', [tip, 1, config]);
    }
    for (const [method, params] of [['getBlocks', [tip, tip]], ['getBlocksWithLimit', [tip, 1]]]) {
      const body = rpc(endpoint, method, [...params, { commitment: 'finalized', minContextSlot: 0 }]);
      check(body, { 'satisfied minimum succeeds': (b) => !b.error && Array.isArray(b.result) });
    }
    if (rewardAddress) {
      const body = rpc(endpoint, 'getInflationReward', [[rewardAddress]]);
      check(body, {
        'inflation reward answered': (b) => !b.error && Array.isArray(b.result) && b.result.length === 1,
        'blockRewardAmount is always present': (b) => {
          const entry = b.result?.[0];
          if (entry === null) return true;
          return 'blockRewardAmount' in entry
            && (entry.blockRewardAmount === null
              || (Number.isSafeInteger(entry.blockRewardAmount) && entry.blockRewardAmount <= entry.amount));
        },
      });
    }
  }
}
