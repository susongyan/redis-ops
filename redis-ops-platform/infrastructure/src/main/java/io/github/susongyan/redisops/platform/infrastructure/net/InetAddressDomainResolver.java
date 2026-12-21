package io.github.susongyan.redisops.platform.infrastructure.net;

import io.github.susongyan.redisops.platform.domain.relation.DomainResolver;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * JDK DNS 解析适配。InetAddress.getAllByName 没有超时参数(内网 DNS 抖起来会挂住调用线程),
 * 丢进守护线程池限时等待;IP 字面量输入 JDK 自身不走 DNS,无需特判。
 * 注意解析是 platform 主机视角,且 JVM 有 DNS 缓存(默认约 30s)——调用方接受这个陈旧度。
 */
@Component
public class InetAddressDomainResolver implements DomainResolver {

    private static final long TIMEOUT_SECONDS = 3;

    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "domain-resolver");
        t.setDaemon(true);
        return t;
    });

    @Override
    public List<String> resolve(String host) {
        Future<List<String>> job = executor.submit(
                () -> Arrays.stream(InetAddress.getAllByName(host)).map(InetAddress::getHostAddress).distinct()
                        .toList());
        try {
            return job.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("dns lookup interrupted: " + host, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("dns lookup failed: " + host, e.getCause());
        } catch (TimeoutException e) {
            job.cancel(true);
            throw new IllegalStateException("dns lookup timed out: " + host, e);
        }
    }
}
