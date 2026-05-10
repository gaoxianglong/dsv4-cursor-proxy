package com.proxy.deepseek.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 代理的运行时配置。
 *
 * <p>所有配置项都映射到 {@code application.yml} 的 {@code deepseek.api.*} 命名空间，
 * 也可以通过命令行参数覆盖（如 {@code --deepseek.api.thinking=disabled}）。
 *
 * <p>各项的语义和默认值在字段上有详细说明。
 */
@ConfigurationProperties(prefix = "deepseek.api")
public class ProxyProperties {

    /**
     * 上游 DeepSeek API 的 base URL。setter 里会自动剥掉末尾的多余斜杠，
     * 避免拼接 {@code base + "/chat/completions"} 时出现双斜杠。
     */
    private String baseUrl = "https://api.deepseek.com";

    /**
     * 兜底模型名。客户端没传 model、或者传了非 deepseek-* 模型时启用。
     * 默认 deepseek-v4-pro 是当前最强的 thinking 模型。
     */
    private String upstreamModel = "deepseek-v4-pro";

    /**
     * thinking 模式开关：{@code "enabled"} 或 {@code "disabled"}。
     * 默认开启——这就是这个代理存在的核心理由（修补 thinking 模式下 reasoning_content 多轮回传问题）。
     * 关闭后表现会退化成普通 OpenAI 风格代理。
     */
    private String thinking = "enabled";

    /**
     * 推理强度。配置允许 low/medium/high/max/xhigh，但 DeepSeek 实际只接受 high/max；
     * {@link com.proxy.deepseek.transform.RequestTransformer#normalizeReasoningEffort} 会做映射。
     * 默认 max 是最高档思考强度，配合 v4-pro 效果最好。
     */
    private String reasoningEffort = "max";

    /**
     * 是否把 reasoning_content 镜像到 content 里给 Cursor 显示思考过程。
     * 默认 true——开启后用户能在 Cursor 里看到模型完整的思考链路，对 debug 体验帮助巨大。
     */
    private boolean displayReasoning = true;

    /**
     * 镜像思考过程的标签样式：
     * <ul>
     *   <li>{@code true}：用 {@code <details><summary>Thinking</summary>...</details>}，
     *       Cursor 会渲染成可折叠块，默认收起；推荐</li>
     *   <li>{@code false}：用 {@code <think>...</think>}，部分客户端把它灰色显示</li>
     * </ul>
     */
    private boolean collapsibleReasoning = true;

    /**
     * 是否给响应附加 CORS 头。本代理通常给本机 Cursor 用，不需要 CORS；
     * 如果要嵌进 web 前端调试再开启。
     */
    private boolean cors = false;

    /**
     * 上游请求超时（秒）。默认 600 秒——thinking 模式 + max effort 下，
     * 上游有时一条请求要思考几分钟，超时设得太短会主动断开。
     */
    private int requestTimeoutSeconds = 600;

    /**
     * 服务端预置的 DeepSeek API key。空字符串表示「不预置」，
     * 此时必须由客户端通过 Authorization header 传入。
     *
     * <p>预置 key 主要用于「内部部署 + 不希望客户端配置 key」的场景，
     * 一般情况下让 Cursor 自己配 key 更灵活。
     */
    private String key = "";

    /** Caffeine 缓存的容量配置。 */
    private Cache cache = new Cache();

    public String getBaseUrl() { return baseUrl; }
    public void setBaseUrl(String baseUrl) {
        // 主动剥掉末尾斜杠，避免后面拼路径时出现 //chat/completions 这种问题。
        this.baseUrl = baseUrl == null ? "" : baseUrl.replaceAll("/+$", "");
    }

    public String getUpstreamModel() { return upstreamModel; }
    public void setUpstreamModel(String upstreamModel) { this.upstreamModel = upstreamModel; }

    public String getThinking() { return thinking; }
    public void setThinking(String thinking) {
        // 大小写无关：用户在 yml 里写 "Enabled" / "ENABLED" 都能识别。
        this.thinking = (thinking == null) ? "enabled" : thinking.trim().toLowerCase();
    }

    public String getReasoningEffort() { return reasoningEffort; }
    public void setReasoningEffort(String reasoningEffort) { this.reasoningEffort = reasoningEffort; }

    public boolean isDisplayReasoning() { return displayReasoning; }
    public void setDisplayReasoning(boolean displayReasoning) { this.displayReasoning = displayReasoning; }

    public boolean isCollapsibleReasoning() { return collapsibleReasoning; }
    public void setCollapsibleReasoning(boolean collapsibleReasoning) { this.collapsibleReasoning = collapsibleReasoning; }

    public boolean isCors() { return cors; }
    public void setCors(boolean cors) { this.cors = cors; }

    public int getRequestTimeoutSeconds() { return requestTimeoutSeconds; }
    public void setRequestTimeoutSeconds(int requestTimeoutSeconds) { this.requestTimeoutSeconds = requestTimeoutSeconds; }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key == null ? "" : key; }

    public Cache getCache() { return cache; }
    public void setCache(Cache cache) { this.cache = cache; }

    /** 便捷访问：thinking 是否开启。 */
    public boolean isThinkingEnabled() {
        return "enabled".equals(thinking);
    }

    /** 便捷访问：thinking 是否被显式禁用（区别于「未配置」）。 */
    public boolean isThinkingDisabled() {
        return "disabled".equals(thinking);
    }

    /** Caffeine 缓存的子配置：容量上限 + 过期时间。 */
    public static class Cache {

        /**
         * 最大缓存条目数。每条 reasoning 会被以多种 key 写入（4 类 × scope/portable 两份），
         * 所以"对话条数"远小于"缓存条数"。10 万条的容量大约能撑住几百轮高强度对话。
         */
        private long maxSize = 100_000;

        /**
         * 写入后过期时间（分钟）。1440 = 24 小时——
         * Cursor 的 long-running 会话很少跨天，过期太快会让缓存失效率上升。
         */
        private long expireAfterWriteMinutes = 1440;

        public long getMaxSize() { return maxSize; }
        public void setMaxSize(long maxSize) { this.maxSize = maxSize; }

        public long getExpireAfterWriteMinutes() { return expireAfterWriteMinutes; }
        public void setExpireAfterWriteMinutes(long expireAfterWriteMinutes) {
            this.expireAfterWriteMinutes = expireAfterWriteMinutes;
        }
    }
}
