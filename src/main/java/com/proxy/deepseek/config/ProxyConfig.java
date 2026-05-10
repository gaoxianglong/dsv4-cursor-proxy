package com.proxy.deepseek.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.netty.channel.ChannelOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import javax.net.ssl.SSLException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Spring 配置类：声明三个核心 bean，并把 {@link ProxyProperties} 注册进容器。
 *
 * <ul>
 *   <li>{@link #webClient(ProxyProperties)} —— 用来调 DeepSeek API 的 WebClient</li>
 *   <li>{@link #reasoningContentCache(ProxyProperties)} —— Caffeine 内存缓存底层</li>
 *   <li>{@link #objectMapper()} —— 共享的 Jackson ObjectMapper</li>
 * </ul>
 */
@Configuration
@EnableConfigurationProperties(ProxyProperties.class)
public class ProxyConfig {

    /**
     * 给 DeepSeek API 调用准备的 WebClient（基于 Netty）。
     *
     * <p>关键配置说明：
     * <ul>
     *   <li>{@code SslContext + InsecureTrustManagerFactory}：信任所有上游证书。
     *       这里只是为了避免企业网络的 MITM 代理证书校验失败；
     *       baseUrl 应当还是用官方 https 地址，不要被理解为「关闭 TLS」。</li>
     *   <li>{@code CONNECT_TIMEOUT_MILLIS=30s}：建连超时。
     *       超过 30s 还没建立 TCP 连接基本就是网络不通了，没必要继续等。</li>
     *   <li>{@code responseTimeout}：从配置读出来。
     *       注意这个是「整体响应超时」——thinking 模式下要给足时间，否则被自己的 client 切断。</li>
     *   <li>{@code maxInMemorySize=50MB}：单次响应内存上限。
     *       Cursor 的请求体偶尔会很大（几十 KB 历史 + tools 定义），上调到 50MB 防爆。</li>
     * </ul>
     */
    @Bean
    public WebClient webClient(ProxyProperties props) throws SSLException {
        SslContext sslContext = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE)
                .build();

        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 30_000)
                .responseTimeout(Duration.ofSeconds(props.getRequestTimeoutSeconds()))
                .secure(spec -> spec.sslContext(sslContext));

        ExchangeStrategies strategies = ExchangeStrategies.builder()
                .codecs(c -> c.defaultCodecs().maxInMemorySize(50 * 1024 * 1024))
                .build();

        return WebClient.builder()
                .baseUrl(props.getBaseUrl())
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .exchangeStrategies(strategies)
                .build();
    }

    /**
     * 用作 reasoning_content 缓存底层的 Caffeine cache。
     *
     * <p>存的是 {@code key -> reasoning} 的纯字符串映射；上层 ReasoningStore 负责
     * 派生 key 并管理多 key 索引。重启会丢失（这是接受的取舍——简单、零依赖）。
     */
    @Bean
    public Cache<String, String> reasoningContentCache(ProxyProperties props) {
        return Caffeine.newBuilder()
                .maximumSize(props.getCache().getMaxSize())
                .expireAfterWrite(props.getCache().getExpireAfterWriteMinutes(), TimeUnit.MINUTES)
                .build();
    }

    /**
     * 全应用共享的 ObjectMapper。
     * 不开任何特殊 feature——所有需要的「字段排序」「紧凑序列化」逻辑放在 MessageSignature 里，
     * 避免污染普通业务序列化的行为。
     */
    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }
}
