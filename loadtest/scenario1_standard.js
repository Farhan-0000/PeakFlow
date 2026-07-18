import http from 'k6/http';
import { check, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export const options = {
    vus: 50,
    duration: '30s',
    thresholds: {
        http_req_failed: ['rate<0.01'], // less than 1% errors
        http_req_duration: ['p(95)<500'], // 95% of requests should be below 500ms
    },
};

const API_URL = __ENV.API_URL || 'http://api:8080/orders';
const PRODUCT_ID = '00000000-0000-0000-0000-000000000001';

export default function () {
    const payload = JSON.stringify({
        items: [
            {
                product_id: PRODUCT_ID,
                quantity: 1
            }
        ]
    });

    const headers = {
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4(),
    };

    const res = http.post(API_URL, payload, { headers });

    check(res, {
        'status is 201': (r) => r.status === 201,
    });
}
