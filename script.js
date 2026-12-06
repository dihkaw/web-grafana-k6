import http from 'k6/http';
import { sleep } from 'k6';

// Semua parameter datang dari environment variable yang diisi app.py
const HOST = __ENV.LT_HOST;
const PATHS = JSON.parse(__ENV.LT_PATHS || '["/"]');
const METHOD = (__ENV.LT_METHOD || 'GET').toUpperCase();
const HEADERS = JSON.parse(__ENV.LT_HEADERS || '{}');
const BODY = __ENV.LT_BODY || '';
const TIMEOUT = parseFloat(__ENV.LT_TIMEOUT || '30') + 's';
const WMIN = parseFloat(__ENV.LT_WAIT_MIN || '1');
const WMAX = Math.max(WMIN, parseFloat(__ENV.LT_WAIT_MAX || '3'));
const USERS = parseInt(__ENV.LT_USERS || '50');
const DURATION = parseInt(__ENV.LT_DURATION || '120');
const RAMP = Math.min(parseInt(__ENV.LT_RAMP || '10'), DURATION);

export const options = {
  scenarios: {
    beban: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: `${RAMP}s`, target: USERS },
        { duration: `${Math.max(DURATION - RAMP, 1)}s`, target: USERS },
      ],
      gracefulRampDown: '5s',
      gracefulStop: '10s',
    },
  },
  discardResponseBodies: true,
  userAgent: 'UjiBeban-k6/1.0',
};

export default function () {
  const path = PATHS[Math.floor(Math.random() * PATHS.length)];
  const body = BODY !== '' && (METHOD === 'POST' || METHOD === 'PUT') ? BODY : null;
  http.request(METHOD, HOST + path, body, { headers: HEADERS, timeout: TIMEOUT, tags: { name: path } });
  sleep(WMIN + Math.random() * (WMAX - WMIN));
}
