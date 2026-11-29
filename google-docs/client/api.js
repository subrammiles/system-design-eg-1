// Tiny REST helper. A write sent to a server that doesn't own the document (e.g. restore)
// gets 307 -> owner. We follow it ourselves: fetch's automatic redirect drops the
// Authorization header when the redirect crosses origins (different host/port).
export function createApi(baseUrl) {
  async function call(method, path, { token, body } = {}) {
    const init = {
      method,
      redirect: 'manual',
      headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    };
    let res = await fetch(`${baseUrl}${path}`, init);
    for (let hops = 0; (res.status === 307 || res.status === 308) && hops < 3; hops++) {
      res = await fetch(res.headers.get('location'), init);
    }
    const json = await res.json().catch(() => ({}));
    return { status: res.status, body: json };
  }
  const ok = async (...a) => {
    const r = await call(...a);
    if (r.status >= 300) throw new Error(`${a[0]} ${a[1]} -> ${r.status} ${JSON.stringify(r.body)}`);
    return r.body;
  };
  return { call, ok };
}
