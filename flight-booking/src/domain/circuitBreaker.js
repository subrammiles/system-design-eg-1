// Circuit breaker for slow/unreliable external systems (airline GDS, payment gateway).
//
//   CLOSED     calls go through; consecutive failures counted
//   OPEN       after `threshold` failures: fail fast for `openMs` (don't wait on a dead dependency)
//   HALF_OPEN  after openMs: let one trial call through; success -> CLOSED, failure -> OPEN again
export class CircuitOpenError extends Error {
  constructor(name) {
    super(`circuit ${name} is open`);
    this.code = 'CIRCUIT_OPEN';
  }
}

export class CircuitBreaker {
  constructor({ name, threshold = 3, openMs = 10_000, timeoutMs = 1000, now = () => Date.now() }) {
    Object.assign(this, { name, threshold, openMs, timeoutMs, now });
    this.state = 'CLOSED';
    this.failures = 0;
    this.openedAt = 0;
  }

  async call(fn) {
    if (this.state === 'OPEN') {
      if (this.now() - this.openedAt < this.openMs) throw new CircuitOpenError(this.name);
      this.state = 'HALF_OPEN';
    }
    let timer;
    try {
      const result = await Promise.race([
        fn(),
        new Promise((_, reject) => { timer = setTimeout(() => reject(Object.assign(new Error(`${this.name} timed out`), { code: 'TIMEOUT' })), this.timeoutMs); }),
      ]);
      this.state = 'CLOSED';
      this.failures = 0;
      return result;
    } catch (err) {
      this.failures++;
      if (this.state === 'HALF_OPEN' || this.failures >= this.threshold) {
        this.state = 'OPEN';
        this.openedAt = this.now();
      }
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }
}
