// Teste de carga: ordens a uma taxa constante (meta 2.000/s em 10 ativos) e,
// em paralelo, leituras de cotação e clientes WebSocket.
//
//   make load                      (RATE=2000 DURATION=60s por padrão)
//   make load RATE=500 DURATION=30s
import http from 'k6/http';
import ws from 'k6/ws';
import { check } from 'k6';
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://kong:8000';
const API = __ENV.API_PREFIX === undefined ? '/api' : __ENV.API_PREFIX; // '' para chamar um serviço direto
const WS_URL = __ENV.WS_URL || 'ws://kong:8000/ws';
const RATE = parseInt(__ENV.RATE || '2000');
const DURATION = __ENV.DURATION || '60s';

// Preço central de cada ativo, em centavos.
const MID = {
  BTC: 35000000, ETH: 1800000, SOL: 90000, ADA: 250, DOT: 4000,
  XRP: 300, LTC: 45000, LINK: 7000, AVAX: 18000, DOGE: 60,
};
const SYMBOLS = Object.keys(MID);

const accepted = new Counter('orders_accepted');
const rejected = new Counter('orders_rejected');
const wsMessages = new Counter('ws_quotes_received');
const wsLag = new Trend('ws_quote_age_ms', true);

export const options = {
  discardResponseBodies: false,
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate', exec: 'placeOrder',
      rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 200, maxVUs: 1500,
    },
    quotes: {
      executor: 'constant-arrival-rate', exec: 'readQuote',
      rate: parseInt(__ENV.QUOTE_RATE || '100'), timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 20, maxVUs: 100,
    },
    websocket: {
      executor: 'per-vu-iterations', exec: 'watchQuotes',
      vus: 20, iterations: 1, maxDuration: DURATION,
    },
  },
  thresholds: {
    'http_req_failed{scenario:orders}': ['rate<0.01'],
    'http_req_duration{scenario:orders}': ['p(95)<100'],
    'http_req_duration{scenario:quotes}': ['p(95)<50'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const USERS = parseInt(__ENV.USERS || '2000');

// Os tokens são assinados aqui com o JWT_SECRET do .env (passado pelo
// scripts/loadtest.sh), no formato que o order-service emite. O login fica de
// fora porque o Kong limita /api/auth a 60 requisições por minuto por IP.
function sign(user, secret) {
  const b64 = (o) => encoding.b64encode(JSON.stringify(o), 'rawurl');
  const now = Math.floor(Date.now() / 1000);
  const body = `${b64({ alg: 'HS256', typ: 'JWT' })}.${b64({ iss: 'exchange-auth', sub: user, iat: now, exp: now + 3600 })}`;
  return `${body}.${crypto.hmac('sha256', secret, body, 'base64rawurl')}`;
}

export function setup() {
  const secret = __ENV.JWT_SECRET;
  if (!secret) throw new Error('defina JWT_SECRET (scripts/loadtest.sh lê do .env)');
  const tokens = [];
  for (let i = 1; i <= USERS; i++) tokens.push(sign(`trader${String(i).padStart(4, '0')}`, secret));
  // Confere um token pelo caminho normal antes de começar.
  const res = http.get(`${BASE}${API}/wallet`, { headers: { Authorization: `Bearer ${tokens[0]}` } });
  check(res, { 'token aceito pelo gateway e pelo serviço': (r) => r.status === 200 });
  return { tokens };
}

export function placeOrder(data) {
  const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
  const side = Math.random() < 0.5 ? 'BUY' : 'SELL';
  // Preços sorteados em ±0,5% do centro: compras e vendas se cruzam.
  const mid = MID[symbol];
  const step = Math.max(1, Math.round(mid * 0.0005));
  const price = mid + (Math.floor(Math.random() * 21) - 10) * step;
  const qty = 1 + Math.floor(Math.random() * 5);
  const token = data.tokens[Math.floor(Math.random() * data.tokens.length)];

  const res = http.post(`${BASE}${API}/orders`, JSON.stringify({ symbol, side, price, qty }), {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
      'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}`,
    },
    tags: { name: 'POST /api/orders' },
  });
  if (res.status === 202) accepted.add(1); else rejected.add(1, { status: String(res.status) });
  check(res, { 'ordem aceita (202)': (r) => r.status === 202 });
}

export function readQuote() {
  const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
  const res = http.get(`${BASE}${API}/quotes/${symbol}`, { tags: { name: 'GET /api/quotes/{symbol}' } });
  check(res, { 'cotação 200 ou 404 (sem negociação ainda)': (r) => r.status === 200 || r.status === 404 });
}

export function watchQuotes() {
  const seconds = parseInt(DURATION) || 60;
  ws.connect(WS_URL, {}, (socket) => {
    socket.on('message', (msg) => {
      const q = JSON.parse(msg);
      wsMessages.add(1);
      wsLag.add(Date.now() - q.executed_at);
    });
    socket.setTimeout(() => socket.close(), (seconds - 1) * 1000);
  });
}

export function handleSummary(data) {
  const out = {};
  out[`/results/k6-${RATE}rps.json`] = JSON.stringify(data, null, 2);
  out.stdout = textSummary(data);
  return out;
}

function textSummary(data) {
  const m = data.metrics;
  const v = (name, stat) => (m[name] && m[name].values[stat] !== undefined ? m[name].values[stat] : NaN);
  const lines = [
    `Taxa pedida: ${RATE} ordens/s por ${DURATION}`,
    `Ordens aceitas: ${v('orders_accepted', 'count')} (${v('orders_accepted', 'rate').toFixed(0)}/s), recusadas: ${v('orders_rejected', 'count') || 0}`,
    `Iterações descartadas (k6 sem VU livre): ${v('dropped_iterations', 'count') || 0}`,
    `POST /api/orders  p50 ${v('http_req_duration{scenario:orders}', 'med').toFixed(1)} ms  p95 ${v('http_req_duration{scenario:orders}', 'p(95)').toFixed(1)} ms  p99 ${v('http_req_duration{scenario:orders}', 'p(99)').toFixed(1)} ms`,
    `GET /api/quotes   p95 ${v('http_req_duration{scenario:quotes}', 'p(95)').toFixed(1)} ms`,
    `WebSocket: ${v('ws_quotes_received', 'count')} cotações recebidas, idade p95 ${v('ws_quote_age_ms', 'p(95)').toFixed(0)} ms`,
  ];
  return lines.join('\n') + '\n';
}
