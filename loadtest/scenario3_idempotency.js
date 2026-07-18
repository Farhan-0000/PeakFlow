import http from 'k6/http';
import { check } from 'k6';

export const options = {
    vus: 50,
    iterations: 50, // Exactly 50 concurrent requests fired at once
    thresholds: {
        http_req_failed: ['rate<0.01'], 
    },
};

const API_URL = __ENV.API_URL || 'http://api:8080/orders';
const PRODUCT_ID = '00000000-0000-0000-0000-000000000001';

// Setup is run exactly once before the VUs start.
export function setup() {
    return `idemp-concurrent-${Math.random().toString(36).substring(2, 15)}`;
}

export default function (sharedKey) {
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
        'Idempotency-Key': sharedKey,
    };

    const res = http.post(API_URL, payload, { headers });

    // The API might return 201 for the first request, and 200 for subsequent requests 
    // depending on exact implementation, or 201 for all if we just replay the cached creation.
    check(res, {
        'status is 201 or 200': (r) => r.status === 201 || r.status === 200,
        'order id present': (r) => r.json('id') !== undefined,
    });
}
