package io.nidhogg.ratelimit;
import com.sun.net.httpserver.HttpServer;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

/** Example HTTP service: actual requests pass through global and per-client quotas. */
public final class Main {
    public static void main(String[] args)throws Exception{
        int port=args.length==0?8081:Integer.parseInt(args[0]);
        var limiter=new RateLimiter(10_000);var global=new RateLimiter.Policy(40,20);var client=new RateLimiter.Policy(5,1);
        HttpServer server=HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(),port),64);
        var pool=new ThreadPoolExecutor(4,4,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(128),new ThreadPoolExecutor.CallerRunsPolicy());server.setExecutor(pool);
        server.createContext("/api/data",ex->{try(ex){
            if(!ex.getRequestURI().getPath().equals("/api/data")){ex.sendResponseHeaders(404,-1);return;}
            if(!ex.getRequestMethod().equals("GET")){ex.getResponseHeaders().set("Allow","GET");ex.sendResponseHeaders(405,-1);return;}
            // Use the socket address, not an untrusted X-Forwarded-For header.
            String address=ex.getRemoteAddress().getAddress().getHostAddress();
            var d=limiter.acquire(new RateLimiter.Quota("global",global,1),new RateLimiter.Quota("client:"+address,client,1));
            int status=d.allowed()?200:d.reason()==RateLimiter.Reason.CAPACITY?503:429;
            if(!d.allowed())ex.getResponseHeaders().set("Retry-After",Long.toString(Math.max(1,(d.retryAfterMillis()+999)/1000)));
            ex.getResponseHeaders().set("Cache-Control","no-store");ex.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");
            byte[] b=("{\"status\":\""+d.reason()+"\",\"remaining\":"+d.remaining()+"}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status,b.length);ex.getResponseBody().write(b);
        }});
        Runtime.getRuntime().addShutdownHook(new Thread(()->{server.stop(0);pool.shutdownNow();}));server.start();System.out.println("Listening on http://localhost:"+server.getAddress().getPort()+"/api/data (loopback only)");
    }
}
