const baseUrl = process.env.LOAD_BASE_URL || 'http://127.0.0.1:8899';
const requests = Math.max(1, Number(process.env.LOAD_REQUESTS || 200));
const concurrency = Math.max(1, Math.min(requests, Number(process.env.LOAD_CONCURRENCY || 20)));
const samples = [];
let failures = 0;
let cursor = 0;

async function worker() {
  while (true) {
    const index = cursor++;
    if (index >= requests) return;
    const started = performance.now();
    try {
      const response = await fetch(`${baseUrl}/api/live`, {headers:{accept:'application/json'}});
      if (!response.ok) failures += 1;
    } catch { failures += 1; }
    samples.push(performance.now() - started);
  }
}

await Promise.all(Array.from({length:concurrency}, worker));
samples.sort((a, b) => a - b);
const percentile = ratio => samples[Math.min(samples.length - 1, Math.ceil(samples.length * ratio) - 1)] || 0;
const result = {baseUrl,requests,concurrency,failures,availability:Number(((requests - failures) / requests).toFixed(5)),p50Ms:Number(percentile(0.5).toFixed(2)),p95Ms:Number(percentile(0.95).toFixed(2)),maxMs:Number((samples.at(-1) || 0).toFixed(2))};
console.log(JSON.stringify(result, null, 2));
if (failures) process.exitCode = 1;
