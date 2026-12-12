import http from 'k6/http';
import { check } from 'k6';

export const options = {
    stages: [
        { duration: '10s', target: 20 },   // 1. Warm up to 20 VUs
        { duration: '15s', target: 100 },  // 2. Ramp up to normal load
        { duration: '15s', target: 250 },  // 3. Push past comfort zone (Stress!)
        { duration: '10s', target: 0 },    // 4. Cool down to 0 VUs (Recovery)
    ],
    thresholds: {
        http_req_failed: ['rate<0.01'],    // Fail test if > 1% requests fail
        http_req_duration: ['p(95)<250'],  // Fail test if P95 latency > 250ms
    },
};

export default function () {
    const res = http.get('http://localhost/async');
    check(res, {
        'is status 200': (r) => r.status === 200,
    });
}