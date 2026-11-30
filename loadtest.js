import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: 200,
  duration: '15s',
};

export default function () {
  const from = __VU % 2 === 0 ? 'acc-1' : 'acc-2';
  const to = __VU % 2 === 0 ? 'acc-2' : 'acc-1';

  const payload = JSON.stringify({
    from_account_id: from,
    to_account_id: to,
    amount_cents: 100,
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `tx-${__VU}-${__ITER}`,
    },
  };

  const res = http.post('http://localhost:8080/transfers', payload, params);

  check(res, {
    'transfer settled (200)': (r) => r.status === 200,
  });
}
