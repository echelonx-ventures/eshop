/**
 * Runtime-neutral client for React Native, Expo, Capacitor, and other mobile
 * shells. Storage is injected so tokens can use Keychain/Keystore on-device.
 */
export class MarketlyMobileClient {
  constructor({baseUrl, context, storage = {get:async () => null, set:async () => {}}, fetchImpl = globalThis.fetch} = {}) {
    if (!baseUrl) throw new Error('baseUrl is required');
    this.baseUrl = baseUrl.replace(/\/$/, '');
    this.context = {...context};
    this.storage = storage;
    this.fetch = fetchImpl;
  }

  async request(path, options = {}) {
    const token = await this.storage.get('accessToken');
    const response = await this.fetch(`${this.baseUrl}/api${path}`, {method:options.method || 'GET', headers:{accept:'application/json','content-type':'application/json',...this.context,...(token ? {authorization:`Bearer ${token}`} : {}),...(options.headers || {})}, body:options.body === undefined ? undefined : JSON.stringify(options.body)});
    const body = response.status === 204 ? null : await response.json();
    if (!response.ok) throw Object.assign(new Error(body?.error?.message || 'Marketly request failed'), {status:response.status,code:body?.error?.code,details:body?.error?.details});
    return body;
  }

  async signIn(email, password) { const session = await this.request('/auth/login', {method:'POST',body:{email,password}}); await this.storage.set('accessToken', session.accessToken); await this.storage.set('refreshToken', session.refreshToken); return session; }
  async refresh(refreshToken) { const token = refreshToken || await this.storage.get('refreshToken'); const session = await this.request('/auth/refresh', {method:'POST',body:{refreshToken:token}}); await this.storage.set('accessToken', session.accessToken); await this.storage.set('refreshToken', session.refreshToken); return session; }
  search(query, options = {}) { return this.request(`/catalog/search?q=${encodeURIComponent(query)}&${new URLSearchParams(options)}`); }
  recommendations(options = {}) { return this.request(`/recommendations?${new URLSearchParams(options)}`); }
  cart() { return this.request('/cart'); }
  addToCart(productId, quantity, options = {}) { return this.request('/cart/items', {method:'POST',body:{productId,quantity,...options}}); }
  checkout(body, idempotencyKey = globalThis.crypto?.randomUUID?.() || `mobile-${Date.now()}-${Math.random().toString(36).slice(2)}`) { return this.request('/orders', {method:'POST',headers:{'idempotency-key':idempotencyKey},body}); }
  publishAnalytics(type, data = {}) { return this.request('/analytics/events', {method:'POST',body:{type,data}}); }
}
