// Experimento de atualização perdida: N negociações concorrentes no grupo de
// controle (naive-service, 3 réplicas atrás do Kong). Cada uma sobe o preço em
// 1 centavo; ao final, preço esperado = inicial + aceitas.
//   MODE=naive|atomic  N=3000  VUS=50
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://kong:8000';
const MODE = __ENV.MODE || 'naive';
const SYMBOL = __ENV.SYMBOL || 'BTC';

export const options = {
  scenarios: {
    trades: { executor: 'shared-iterations', vus: parseInt(__ENV.VUS || '50'), iterations: parseInt(__ENV.N || '3000'), maxDuration: '5m' },
  },
};

export function setup() {
  http.post(`${BASE}/api/naive/assets/${SYMBOL}/reset`);
}

export default function () {
  const res = http.post(`${BASE}/api/naive/trades`, JSON.stringify({ symbol: SYMBOL, mode: MODE }),
    { headers: { 'Content-Type': 'application/json' } });
  check(res, { 'aceita (204)': (r) => r.status === 204 });
}

export function teardown() {
  const r = http.get(`${BASE}/api/naive/assets/${SYMBOL}`).json();
  console.log(`RESULTADO modo=${MODE} aceitas=${r.trades_accepted} preço=${r.price} esperado=${r.expected_price} perdidas=${r.lost_updates}`);
}
