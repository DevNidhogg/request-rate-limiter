# Request Rate Limiter

An in-process Java library for enforcing hierarchical request quotas. It is intended for API endpoints, gateways, and services that need bounded admission without a separate database or broker.

## Build and run

Java 17 or later. Run `build.bat` on Windows or `./build.sh` on Unix to generate `dist/app.jar`.

```sh
java -jar dist/app.jar 8081
curl -i http://localhost:8081/api/data
```

The HTTP example listens on loopback only, uses four worker threads with a bounded executor queue, and enforces both a global quota (40 tokens, 20 per second) and a client quota (5 tokens, 1 per second). It responds with 200 on admission, 429 when limited, and 503 if the tracked-key capacity is exhausted. Rejections carry Retry-After. The example does not trust X-Forwarded-For; client identity comes from the remote socket.

## Integration

Build the JAR or install the Maven artifact `io.nidhogg:request-rate-limiter:1.0.0` locally with `mvn install` (Maven may download build plugins).

```java
import io.nidhogg.ratelimit.RateLimiter;

var limiter = new RateLimiter(10_000);
var global = new RateLimiter.Policy(100, 50);
var client = new RateLimiter.Policy(10, 2);

var decision = limiter.acquire(
    new RateLimiter.Quota("global", global, 1),
    new RateLimiter.Quota("client:42", client, 1)
);
if (decision.allowed()) {
    // Invoke the protected service.
} else {
    // Map the reason and retryAfterMillis to the HTTP response.
}
```

Keep one limiter per service instance. Keys must be namespaced and derived from trusted authentication or network identity. The example uses IP addresses; it is not a complete authentication or DDoS defense system.

## Admission algorithm

```mermaid
flowchart TD
    A[Request quotas] --> B[Validate unique keys and policies]
    B --> C[Refill all requested buckets]
    C --> D{All quotas have enough tokens?}
    D -->|No| E[Reject without charging any quota]
    D -->|Yes| F[Commit every deduction atomically]
```

A bucket contains its capacity, refill rate, available tokens, and last timestamp. Refill computes the elapsed time using System.nanoTime and caps tokens at capacity. Each request stages up to 32 quota decisions under one synchronized lock. Only when every quota has sufficient tokens does the engine commit the deductions. The maximum wait across insufficient quotas becomes the retry estimate.

Policies are immutable for tracked keys. Buckets are only evicted when fully replenished, so creating new identities cannot reset a partially depleted quota. If no safe eviction is possible, the engine rejects new keys rather than growing without bounds.

## Complexity and limits

Ordinary admission takes O(k) time for k quotas with expected constant-time hash lookups; capacity eviction can scan O(n) tracked keys. Space is O(n + k), bounded by the configured key limit and 32 quotas per request. The engine is thread-safe within a single JVM, but the synchronized critical section may become a bottleneck at high concurrency.

The limiter uses double-precision token arithmetic, not exact fractional accounting. State is not persisted or shared across instances. Use a distributed coordination backend for multi-node quotas. Retry estimates do not guarantee a future admission under competing requests.

## Local validation

The Java 17-targeted code was compiled with JDK 21. Local checks included refill, hierarchical atomic admission, bounded key capacity, real HTTP requests, and a concurrent burst of 1,000 calls against a 100-token policy in which exactly 100 were admitted. Native Windows and Maven execution were not verified.
