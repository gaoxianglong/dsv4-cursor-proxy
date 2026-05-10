package com.proxy.deepseek.transform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.List;

/**
 * {@link RequestTransformer#prepare} 的输出包：把转换后准备发给上游的 payload，
 * 以及一些供后续阶段（流式响应处理、缓存写回）使用的上下文一并打包。
 *
 * <p>各字段说明：
 * <ul>
 *   <li>{@code payload} —— 已经按 DeepSeek 严格契约重写过的请求体，可以直接序列化发出</li>
 *   <li>{@code originalModel} —— Cursor 原始请求里的 model 名（用于把响应里的 model 字段还原）</li>
 *   <li>{@code upstreamModel} —— 实际发给 DeepSeek 的 model（可能是 fallback 后的名字）</li>
 *   <li>{@code cacheNamespace} —— 当前请求对应的缓存 namespace（base_url + 模型族 + thinking 配置 + auth hash）</li>
 *   <li>{@code patchedReasoningMessages} —— 注入了缓存 reasoning 的 assistant 消息条数（仅做日志/统计）</li>
 *   <li>{@code missingReasoningMessages} —— 仍然缺 reasoning 的 assistant 消息条数（仅做日志/统计）</li>
 *   <li>{@code recordResponseMessages} —— 「修复前」的规范化消息列表，用作后续把响应里的
 *       reasoning_content 写回缓存时的 prior_messages 上下文</li>
 *   <li>{@code recordResponseScope} —— 上述消息列表对应的 conversationScope hash</li>
 * </ul>
 *
 * <p>之所以分「修复前」和「修复后」两份消息列表：
 * 「修复后」要发给上游（包含被注入的 reasoning_content），但写回缓存用的 scope 必须用
 * 「修复前」的版本来算，否则下一轮 Cursor 发来的（仍然缺 reasoning 的）请求算出的 scope
 * 就和我们存的 key 对不上了。
 */
public class PreparedRequest {

    private final ObjectNode payload;
    private final String originalModel;
    private final String upstreamModel;
    private final String cacheNamespace;
    private final int patchedReasoningMessages;
    private final int missingReasoningMessages;
    private final List<JsonNode> recordResponseMessages;
    private final String recordResponseScope;

    public PreparedRequest(ObjectNode payload,
                           String originalModel,
                           String upstreamModel,
                           String cacheNamespace,
                           int patchedReasoningMessages,
                           int missingReasoningMessages,
                           List<JsonNode> recordResponseMessages,
                           String recordResponseScope) {
        this.payload = payload;
        this.originalModel = originalModel;
        this.upstreamModel = upstreamModel;
        this.cacheNamespace = cacheNamespace;
        this.patchedReasoningMessages = patchedReasoningMessages;
        this.missingReasoningMessages = missingReasoningMessages;
        this.recordResponseMessages = recordResponseMessages;
        this.recordResponseScope = recordResponseScope;
    }

    public ObjectNode payload() { return payload; }
    public String originalModel() { return originalModel; }
    public String upstreamModel() { return upstreamModel; }
    public String cacheNamespace() { return cacheNamespace; }
    public int patchedReasoningMessages() { return patchedReasoningMessages; }
    public int missingReasoningMessages() { return missingReasoningMessages; }
    public List<JsonNode> recordResponseMessages() { return recordResponseMessages; }
    public String recordResponseScope() { return recordResponseScope; }

    /** 客户端是否要求流式响应。判断依据是 payload 里的 {@code stream} 字段。 */
    public boolean isStream() {
        JsonNode s = payload.get("stream");
        return s != null && s.asBoolean(false);
    }
}
