package com.proxy.deepseek.cache;

import com.fasterxml.jackson.databind.JsonNode;
import com.github.benmanes.caffeine.cache.Cache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * 多 key 索引的 reasoning_content 缓存。
 *
 * <p>解决的核心问题：DeepSeek thinking 模式要求多轮对话里把上一轮 assistant 消息的
 * {@code reasoning_content} 原样回传，但 Cursor / 其他 OpenAI 兼容客户端不会保存这个字段，
 * 所以代理必须在收到上游响应时把 reasoning 缓存下来，下一轮请求过来时再注回去。
 *
 * <p>「多 key」是关键：同一条逻辑上的 assistant 消息，在 Cursor 重组上下文时可能：
 * <ul>
 *   <li>tool_call.id 被重写（流式响应中途断开后的兜底）</li>
 *   <li>arguments 被重新格式化（空白、顺序）</li>
 *   <li>整个上下文 scope 变化（比如插入了新的 system 消息）</li>
 * </ul>
 * 因此每条 reasoning 都会被以下面四种 key 写入一次：
 * <ol>
 *   <li>消息整体签名（signature） —— 同一条消息保持不变时最稳定</li>
 *   <li>tool_call.id —— 大多数情况下 DeepSeek 会保留</li>
 *   <li>tool_call 内容签名（id 去掉、arguments 标准化后的 hash）</li>
 *   <li>tool_call 函数名 —— 最弱兜底，覆盖流被中断时连 id 都没拿到的情况</li>
 * </ol>
 *
 * <p>每种 key 还会派生两个变体：
 * <ul>
 *   <li>{@code scope:<conversationScope>:...}：绑定到完整对话 scope 的精确 key</li>
 *   <li>{@code namespace:<...>:turn:<turnContextSignature>:...}：跨 scope 的 portable key，
 *       用于 Cursor 截断历史后仍能命中</li>
 * </ul>
 *
 * <p>底层用 Caffeine 内存缓存（重启会丢失）；如果要持久化，可以替换 {@link #cache}
 * 的实现并保持 {@code Cache<String, String>} 这个抽象不变。
 */
@Service
public class ReasoningStore {

    private static final Logger log = LoggerFactory.getLogger(ReasoningStore.class);

    private final Cache<String, String> cache;

    public ReasoningStore(Cache<String, String> reasoningContentCache) {
        this.cache = reasoningContentCache;
    }

    /** 单 key 写入。null 直接忽略，避免污染缓存。 */
    public void put(String key, String reasoning) {
        if (reasoning == null) return;
        cache.put(key, reasoning);
    }

    /** 单 key 读取。未命中返回 null。 */
    public String get(String key) {
        return cache.getIfPresent(key);
    }

    /**
     * 把一条 assistant 消息的 reasoning_content 写入「所有派生 key」。
     *
     * <p>会自动跳过：
     * <ul>
     *   <li>非 assistant 角色的消息</li>
     *   <li>没有 reasoning_content 字段（或字段不是字符串）的消息</li>
     * </ul>
     *
     * @param message          要存的 assistant 消息（必须包含 reasoning_content）
     * @param scope            当前对话的 scope hash（用于 scope-bound key）
     * @param cacheNamespace   namespace（用于 portable key，传 null/"" 则不写 portable key）
     * @param priorMessages    截至此条消息的上文消息列表，用于算 turnContextSignature
     * @return 实际写入的 key 数量。
     */
    public int storeAssistantMessage(JsonNode message,
                                     String scope,
                                     String cacheNamespace,
                                     List<JsonNode> priorMessages) {
        if (message == null || !"assistant".equals(message.path("role").asText(""))) return 0;
        JsonNode reasoningNode = message.get("reasoning_content");
        if (reasoningNode == null || !reasoningNode.isTextual()) return 0;
        String reasoning = reasoningNode.asText();
        if (reasoning == null) return 0;

        // LinkedHashSet 既去重又保留插入顺序，方便日志按可预测顺序输出。
        LinkedHashSet<String> keys = new LinkedHashSet<>(scopedReasoningKeys(message, scope));
        if (priorMessages != null) {
            keys.addAll(portableReasoningKeys(message, cacheNamespace, priorMessages));
        }
        for (String key : keys) {
            put(key, reasoning);
        }
        if (log.isDebugEnabled()) {
            log.debug("stored reasoning under {} key(s), reasoning_len={}", keys.size(), reasoning.length());
        }
        return keys.size();
    }

    /**
     * 给定一条「缺 reasoning_content」的 assistant 消息，按所有派生 key 依次去缓存里查。
     * 命中即返回；全部 miss 返回 null。
     *
     * <p>查找顺序故意做成：先查 scope-bound key（精确匹配优先），再查 portable key（兜底）。
     */
    public String lookupForMessage(JsonNode message,
                                   String scope,
                                   String cacheNamespace,
                                   List<JsonNode> priorMessages) {
        for (String key : scopedReasoningKeys(message, scope)) {
            String reasoning = get(key);
            if (reasoning != null) return reasoning;
        }
        if (priorMessages != null) {
            for (String key : portableReasoningKeys(message, cacheNamespace, priorMessages)) {
                String reasoning = get(key);
                if (reasoning != null) return reasoning;
            }
        }
        return null;
    }

    /**
     * 命中「scope-bound key」之后，把对应 reasoning 也写一份进所有「portable key」。
     * 这样下一轮哪怕 scope 又变了，靠 portable key 也能命中，避免走「重新生成 reasoning」的高代价路径。
     */
    public int backfillPortableAliases(JsonNode message,
                                       String reasoning,
                                       String cacheNamespace,
                                       List<JsonNode> priorMessages) {
        if (reasoning == null) return 0;
        List<String> keys = portableReasoningKeys(message, cacheNamespace, priorMessages);
        for (String key : new LinkedHashSet<>(keys)) {
            put(key, reasoning);
        }
        return keys.size();
    }

    /* ---------------- key 派生（scope-bound） ---------------- */

    /**
     * 派生「绑定到具体对话 scope」的 4 类 key：
     * <ul>
     *   <li>{@code scope:<scope>:signature:<messageSignature>}</li>
     *   <li>{@code scope:<scope>:tool_call:<toolCallId>}（每个 tool_call 一个）</li>
     *   <li>{@code scope:<scope>:tool_call_signature:<toolCallContentHash>}（每个 tool_call 一个）</li>
     *   <li>{@code scope:<scope>:tool_name:<functionName>}（每个 tool_call 一个）</li>
     * </ul>
     * scope 一变（哪怕只是历史多了一条 system），这些 key 全部失效——这是它们「精确」的代价。
     */
    public static List<String> scopedReasoningKeys(JsonNode message, String scope) {
        List<String> keys = new ArrayList<>();
        keys.add("scope:" + scope + ":signature:" + MessageSignature.messageSignature(message));
        for (String id : MessageSignature.toolCallIds(message)) {
            keys.add("scope:" + scope + ":tool_call:" + id);
        }
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray()) {
            for (JsonNode tc : toolCalls) {
                if (tc.isObject()) {
                    keys.add("scope:" + scope + ":tool_call_signature:" + MessageSignature.toolCallSignature(tc));
                }
            }
        }
        for (String name : MessageSignature.toolCallNames(message)) {
            keys.add("scope:" + scope + ":tool_name:" + name);
        }
        return keys;
    }

    /* ---------------- key 派生（portable） ---------------- */

    /**
     * 派生「跨 scope 仍能命中」的 portable key。
     *
     * <p>portable 的关键是把 scope 替换成 {@code namespace + turnContextSignature}：
     * <ul>
     *   <li>namespace 锁住「同一个 API key + 同一个模型族 + 同样 thinking 配置」</li>
     *   <li>turnContextSignature 只 hash「最后一个连续 user 消息块到现在」的内容，
     *       不计 system 消息——这样 IDE 工具栏抖出的 system 不会让 key 漂移</li>
     * </ul>
     *
     * @return cacheNamespace/priorMessages 任一为空时返回空列表（没法算出有意义的 portable key）
     */
    public static List<String> portableReasoningKeys(JsonNode message,
                                                     String cacheNamespace,
                                                     List<JsonNode> priorMessages) {
        if (cacheNamespace == null || cacheNamespace.isEmpty() || priorMessages == null) {
            return List.of();
        }
        String turn = MessageSignature.turnContextSignature(priorMessages);
        String prefix = "namespace:" + cacheNamespace + ":turn:" + turn + ":";
        List<String> keys = new ArrayList<>();
        keys.add(prefix + "signature:" + MessageSignature.messageSignature(message));
        for (String id : MessageSignature.toolCallIds(message)) {
            keys.add(prefix + "tool_call:" + id);
        }
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray()) {
            for (JsonNode tc : toolCalls) {
                if (tc.isObject()) {
                    keys.add(prefix + "tool_call_signature:" + MessageSignature.toolCallSignature(tc));
                }
            }
        }
        for (String name : MessageSignature.toolCallNames(message)) {
            keys.add(prefix + "tool_name:" + name);
        }
        return keys;
    }
}
