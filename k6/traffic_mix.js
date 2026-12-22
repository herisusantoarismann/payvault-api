import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:18080';
const TEST_EMAIL = __ENV.TEST_EMAIL || 'k6_load@test.local';
const TEST_PASSWORD = __ENV.TEST_PASSWORD || 'TestUser123!';
const PRODUCT_ID = Number(__ENV.PRODUCT_ID || 1);
const PRODUCT_PRICE = Number(__ENV.PRODUCT_PRICE || 300000);

export const options = {
  vus: Number(__ENV.VUS || 10),
  duration: __ENV.DURATION || '10s',
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<500'],
  },
};

function uuidv4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

export function setup() {
  http.post(
    `${BASE_URL}/api/auth/register`,
    JSON.stringify({ email: TEST_EMAIL, password: TEST_PASSWORD }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  const loginRes = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ email: TEST_EMAIL, password: TEST_PASSWORD }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(loginRes, { 'setup login 200': (r) => r.status === 200 });

  const setCookie = loginRes.headers['Set-Cookie'];
  const cookieList = Array.isArray(setCookie) ? setCookie : [setCookie];
  const cookieHeader = cookieList
    .filter(Boolean)
    .map((c) => c.split(';')[0])
    .join('; ');

  return { cookie: cookieHeader };
}

export default function (data) {
  const roll = Math.random();

  if (roll < 0.7) {
    const res = http.get(`${BASE_URL}/api/products?q=lap&limit=20`);
    check(res, { 'browse products 200': (r) => r.status === 200 });
  } else if (roll < 0.9) {
    const res = http.get(`${BASE_URL}/api/orders?limit=10`, {
      headers: { Cookie: data.cookie },
    });
    check(res, { 'list orders 200': (r) => r.status === 200 });
  } else {
    const res = http.post(
      `${BASE_URL}/api/checkout`,
      JSON.stringify({
        items: [{ product_id: PRODUCT_ID, qty: 1 }],
        expected_total: PRODUCT_PRICE,
      }),
      {
        headers: {
          'Content-Type': 'application/json',
          Cookie: data.cookie,
          'Idempotency-Key': uuidv4(),
        },
      }
    );
    check(res, {
      'checkout 201 or 400(out-of-stock)': (r) => r.status === 201 || r.status === 400,
    });
  }

  sleep(0.1);
}
