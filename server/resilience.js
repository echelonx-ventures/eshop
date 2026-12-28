const circuits = new Map();

function stateFor(key) {
  const current = circuits.get(key);
  if (current) return current;
  const state = {failures:0, openedAt:0};
  circuits.set(key, state);
  return state;
}

export async function withTimeout(task, timeoutMs, message = 'Provider request timed out') {
  let timer;
  try {
    return await Promise.race([
      task(),
      new Promise((_, reject) => { timer = setTimeout(() => reject(Object.assign(new Error(message), {code:'provider_timeout'})), timeoutMs); })
    ]);
  } finally { clearTimeout(timer); }
}

export async function withProviderResilience(key, task, options = {}) {
  const timeoutMs = Math.max(100, Number(options.timeoutMs || 10000));
  const retries = Math.max(0, Number(options.retries ?? 2));
  const failureThreshold = Math.max(1, Number(options.failureThreshold || 5));
  const resetMs = Math.max(1000, Number(options.resetMs || 30000));
  const state = stateFor(key);
  if (state.openedAt && Date.now() - state.openedAt < resetMs) throw Object.assign(new Error('Provider circuit is open'), {code:'provider_circuit_open'});
  let lastError;
  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      const result = await withTimeout(task, timeoutMs);
      state.failures = 0;
      state.openedAt = 0;
      return result;
    } catch (error) {
      lastError = error;
      if (attempt < retries) await new Promise(resolve => setTimeout(resolve, Math.min(1000, 100 * 2 ** attempt)));
    }
  }
  state.failures += 1;
  if (state.failures >= failureThreshold) state.openedAt = Date.now();
  throw lastError;
}

export function resetProviderCircuit(key) { circuits.delete(key); }
