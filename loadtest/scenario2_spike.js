import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export const options = {
    stages: [
        { duration: '5s', target: 500 }, // Ramp up to 500 VUs in 5s
        { duration: '15s', target: 500 }, // Hold 500 VUs for 15s
        { duration: '5s', target: 0 },    // Ramp down to 0 VUs in 5s
    ],
    thresholds: {
        http_req_failed: ['rate<0.05'], // Spike might cause some errors, but we want it below 5%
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
