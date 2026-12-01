// Payment gateway client. Every outcome is mapped to exactly one of:
//   SUCCEEDED  money captured
//   FAILED     definitively not charged (declined)
//   UNKNOWN    we can't tell (timeout, 5xx, network) -> NEVER assume either way; reconcile later
export class GatewayClient {
  constructor({ baseUrl, timeoutMs }) {
    Object.assign(this, { baseUrl, timeoutMs });
  }

  async post(path, body) {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(this.timeoutMs),
    });
    return { status: res.status, json: await res.json().catch(() => ({})) };
  }

  async charge({ idempotency_key: key, amount, source }) {
    try {
      const r = await this.post('/v1/charges', { idempotency_key: key, amount, currency: 'INR', source });
      if (r.status === 200 && r.json.status === 'succeeded') return { status: 'SUCCEEDED', ref: r.json.id };
      if (r.status === 402) return { status: 'FAILED', error: r.json.decline_code ?? 'declined' };
      return { status: 'UNKNOWN', error: `gateway HTTP ${r.status}` };
    } catch (err) {
      return { status: 'UNKNOWN', error: err.name === 'TimeoutError' ? 'gateway timeout' : err.message };
    }
  }

  async lookup(key) {
    try {
      const res = await fetch(`${this.baseUrl}/v1/charges?idempotency_key=${encodeURIComponent(key)}`, { signal: AbortSignal.timeout(this.timeoutMs) });
      if (res.status === 404) return { status: 'FAILED', error: 'charge never created' };
      const c = await res.json();
      if (c.status === 'succeeded') return { status: 'SUCCEEDED', ref: c.id };
      if (c.status === 'failed') return { status: 'FAILED', error: c.decline_code ?? 'failed' };
      return { status: 'UNKNOWN' };
    } catch {
      return { status: 'UNKNOWN' };
    }
  }

  async refund({ idempotency_key: key, charge_id: chargeId, amount }) {
    try {
      const r = await this.post('/v1/refunds', { idempotency_key: key, charge_id: chargeId, amount });
      return r.status === 200 ? { status: 'SUCCEEDED', ref: r.json.id } : { status: 'FAILED', error: r.json.error };
    } catch (err) {
      return { status: 'UNKNOWN', error: err.message };
    }
  }
}
