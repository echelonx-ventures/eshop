import {HttpError} from './http.js';
import {query} from './db.js';

export function createRateLimiter({windowMs = 60000, max = 300, key = request => request.ip} = {}) {
  const buckets = new Map();
  let lastSweep = Date.now();
  return async (req, res, next) => {
    const now = Date.now();
    if (now - lastSweep > windowMs) { for (const [bucketKey, bucket] of buckets) if (bucket.resetAt <= now) buckets.delete(bucketKey); lastSweep = now; }
    const bucketKey = String(key(req));
    let current;
    try {
      const result = await query(`insert into rate_limit_buckets (bucket_key,window_started_at,request_count,updated_at) values ($1,now(),1,now()) on conflict (bucket_key) do update set window_started_at = case when rate_limit_buckets.window_started_at <= now() - ($2 * interval '1 millisecond') then now() else rate_limit_buckets.window_started_at end, request_count = case when rate_limit_buckets.window_started_at <= now() - ($2 * interval '1 millisecond') then 1 else rate_limit_buckets.request_count + 1 end, updated_at = now() returning extract(epoch from window_started_at) * 1000 as "windowStarted",request_count as count`, [bucketKey, windowMs]);
      const row = result.rows[0];
      current = {count:Number(row.count), resetAt:Number(row.windowStarted) + windowMs};
    } catch {
      const bucket = buckets.get(bucketKey);
      current = bucket && bucket.resetAt > now ? bucket : {count:0, resetAt:now + windowMs};
      current.count += 1; buckets.set(bucketKey, current);
    }
    res.setHeader('x-ratelimit-limit', max); res.setHeader('x-ratelimit-remaining', Math.max(0, max - current.count)); res.setHeader('x-ratelimit-reset', Math.ceil(current.resetAt / 1000));
    if (current.count > max) { res.setHeader('retry-after', Math.ceil((current.resetAt - now) / 1000)); return next(new HttpError(429, 'Too many requests. Try again later.', 'rate_limit_exceeded')); }
    next();
  };
}
