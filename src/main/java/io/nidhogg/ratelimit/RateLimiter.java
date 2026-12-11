package io.nidhogg.ratelimit;

import java.time.Duration;
import java.util.*;
import java.util.function.LongSupplier;

/** Bounded, in-process token bucket. Admission of a set of quotas is atomic. */
public final class RateLimiter {
    public record Policy(int capacity, double tokensPerSecond) {
        public Policy { if(capacity<1||capacity>1_000_000||!Double.isFinite(tokensPerSecond)||tokensPerSecond<0.000001||tokensPerSecond>1_000_000)throw new IllegalArgumentException("Invalid policy"); }
    }
    public record Quota(String key, Policy policy, int cost) {
        public Quota { Objects.requireNonNull(key);Objects.requireNonNull(policy);if(key.isBlank()||key.length()>256||cost<1||cost>policy.capacity)throw new IllegalArgumentException("Invalid quota"); }
    }
    public enum Reason { ALLOWED, LIMITED, CAPACITY }
    public record Decision(Reason reason, long retryAfterMillis, int remaining) { public boolean allowed(){return reason==Reason.ALLOWED;} }
    private record Bucket(Policy policy,double tokens,long time) {}
    private final Map<String,Bucket> buckets=new HashMap<>();
    private final int maxKeys;
    private final LongSupplier clock;
    public RateLimiter(int maxKeys){this(maxKeys,System::nanoTime);}
    public RateLimiter(int maxKeys,LongSupplier clock){if(maxKeys<1||maxKeys>1_000_000)throw new IllegalArgumentException("maxKeys out of range");this.maxKeys=maxKeys;this.clock=Objects.requireNonNull(clock);}
    private static Bucket refill(Bucket b,long now){long elapsed=Math.max(0,now-b.time);return new Bucket(b.policy,Math.min(b.policy.capacity,b.tokens+elapsed/1e9*b.policy.tokensPerSecond),now);}
    public synchronized Decision acquire(Quota... requested){
        if(requested.length==0||requested.length>32)throw new IllegalArgumentException("Supply 1..32 distinct quotas");
        var keys=new HashSet<String>();int missing=0;long now=clock.getAsLong();
        for(Quota q:requested){Objects.requireNonNull(q);if(!keys.add(q.key))throw new IllegalArgumentException("Duplicate quota key");Bucket b=buckets.get(q.key);if(b==null)missing++;else if(!b.policy.equals(q.policy))throw new IllegalArgumentException("Policy changed for existing key");}
        if(buckets.size()+missing>maxKeys){
            // Only fully replenished buckets may be evicted: no rate-limit bypass by churn.
            var it=buckets.entrySet().iterator();while(it.hasNext()&&buckets.size()+missing>maxKeys){var e=it.next();if(!keys.contains(e.getKey())){Bucket b=refill(e.getValue(),now);if(b.tokens>=b.policy.capacity)it.remove();}}
            if(buckets.size()+missing>maxKeys)return new Decision(Reason.CAPACITY,1000,0);
        }
        long wait=0;int remaining=Integer.MAX_VALUE;var staged=new ArrayList<Bucket>(requested.length);
        for(Quota q:requested){Bucket b=buckets.get(q.key);b=b==null?new Bucket(q.policy,q.policy.capacity,now):refill(b,now);staged.add(b);if(b.tokens<q.cost){double millis=(q.cost-b.tokens)/q.policy.tokensPerSecond*1000;wait=Math.max(wait,Math.max(1,(long)Math.ceil(millis)));}remaining=Math.min(remaining,(int)Math.floor(b.tokens));}
        if(wait>0)return new Decision(Reason.LIMITED,wait,remaining);
        remaining=Integer.MAX_VALUE;
        for(int i=0;i<requested.length;i++){Quota q=requested[i];Bucket b=staged.get(i);double left=b.tokens-q.cost;buckets.put(q.key,new Bucket(b.policy,left,now));remaining=Math.min(remaining,(int)Math.floor(left));}
        return new Decision(Reason.ALLOWED,0,remaining);
    }
    public synchronized int trackedKeys(){return buckets.size();}
    public synchronized int evictReplenished(){long now=clock.getAsLong();int before=buckets.size();buckets.values().removeIf(b->{Bucket r=refill(b,now);return r.tokens>=r.policy.capacity;});return before-buckets.size();}
}
