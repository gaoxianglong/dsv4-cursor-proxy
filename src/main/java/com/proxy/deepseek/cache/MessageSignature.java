package com.proxy.deepseek.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * 多 key reasoning 缓存所依赖的「签名/哈希」工具集。
 *
 * <p>背景：
 * DeepSeek thinking 模式要求在多轮对话里，把上一轮 assistant 消息的
 * {@code reasoning_content} 原样回传。而 Cursor 不会保存 reasoning_content，
 * 所以代理需要自己把每条 assistant 消息的 reasoning 缓存下来，下一轮再注回去。
 *
 * <p>问题在于：「同一条逻辑上的 assistant 消息」在不同轮次中，可能因为
 * Cursor 重新组装、tool_call.id 变化、参数顺序不同等原因，导致简单的
 * 「内容做 hash」无法稳定命中。所以我们对每条 assistant 消息派生出多种 key：
 * <ul>
 *   <li>消息整体签名（content + tool_calls 标准化后的 hash）</li>
 *   <li>每个 tool_call.id（DeepSeek 多数情况下会保留）</li>
 *   <li>每个 tool_call 的内容签名（id 去掉、arguments 标准化后的 hash）</li>
 *   <li>每个 tool 的函数名（最弱的兜底，用于流被中断时也能命中）</li>
 * </ul>
 *
 * <p>这些 key 的稳定性依赖于「同一份 JSON 不论字段顺序、空白怎样，hash 都相等」，
 * 所以本类提供了一套「规范化 JSON」：
 * <ol>
 *   <li>对象的字段按字典序升序排列</li>
 *   <li>不输出多余空白（紧凑格式）</li>
 *   <li>tool_call.arguments 强制转成字符串（DeepSeek 严格要求）</li>
 *   <li>所有 null/缺失字段统一处理</li>
 * </ol>
 */
public final class MessageSignature {

    /** 规范化输出 JSON 的 mapper：字段名升序，便于 hash 稳定。 */
    private static final ObjectMapper CANONICAL = JsonMapper.builder()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
            .build();

    private MessageSignature() {}

    /**
     * 对任意 UTF-8 字符串计算 SHA-256 的小写十六进制摘要。
     * 选 SHA-256 而非更便宜的 hash 是为了 key 长度可控、冲突可忽略不计。
     */
    public static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * 对 JsonNode 做「字段排序 + 紧凑序列化」后再算 SHA-256。
     * 同一份语义但字段顺序不同的 JSON，结果也保证一致。
     */
    public static String sha256Json(JsonNode node) {
        try {
            JsonNode sorted = sortKeys(node);
            String canonical = CANONICAL.writeValueAsString(sorted);
            return sha256(canonical);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to canonicalize JSON", e);
        }
    }

    /**
     * 把一个 tool_call 标准化成「可比较」的形式：
     * <ul>
     *   <li>字段顺序固定为 id / type / function</li>
     *   <li>缺少 type 默认补 "function"</li>
     *   <li>function.name 缺失补空字符串</li>
     *   <li>function.arguments 强制转字符串：
     *       <ul>
     *         <li>原本就是 string，直接用</li>
     *         <li>是 JSON 对象/数组，用规范化 JSON 序列化（字段升序）</li>
     *         <li>null/缺失，置为 ""</li>
     *       </ul>
     *   </li>
     * </ul>
     * 这样不论 Cursor 上一轮把 arguments 给我们的是 string 还是 object，
     * 算出来的 tool_call_signature 都稳定。
     */
    public static ObjectNode normalizeToolCall(JsonNode toolCall) {
        ObjectNode normalized = JsonNodeFactory.instance.objectNode();
        if (toolCall == null || !toolCall.isObject()) {
            // 输入压根不是对象时，给一个最小可用的占位 tool_call。
            normalized.put("type", "function");
            ObjectNode fn = normalized.putObject("function");
            fn.put("name", "");
            fn.put("arguments", "");
            return normalized;
        }
        String id = toolCall.path("id").asText("");
        String type = toolCall.path("type").asText("");
        normalized.put("id", id);
        normalized.put("type", type.isEmpty() ? "function" : type);

        JsonNode fnNode = toolCall.path("function");
        ObjectNode fn = normalized.putObject("function");
        String name = fnNode.path("name").asText("");
        fn.put("name", name == null ? "" : name);

        JsonNode argsNode = fnNode.path("arguments");
        String argsString;
        if (argsNode.isMissingNode() || argsNode.isNull()) {
            argsString = "";
        } else if (argsNode.isTextual()) {
            // OpenAI / DeepSeek 规范本来就要求 arguments 是字符串，直接用。
            argsString = argsNode.asText("");
        } else {
            // 极少数客户端会给 object/array：用规范化 JSON 序列化保证 hash 稳定。
            try {
                argsString = CANONICAL.writeValueAsString(sortKeys(argsNode));
            } catch (JsonProcessingException e) {
                argsString = argsNode.toString();
            }
        }
        fn.put("arguments", argsString);
        return normalized;
    }

    /**
     * 计算一个 tool_call 的「内容签名」——故意不包含 id。
     *
     * <p>用途：当 tool_call.id 在新一轮里被重排或改写，仅靠 id 命不中缓存时，
     * 可以退化为按内容（function.name + 标准化后的 arguments）匹配。
     */
    public static String toolCallSignature(JsonNode toolCall) {
        ObjectNode normalized = normalizeToolCall(toolCall);
        normalized.remove("id");
        return sha256Json(normalized);
    }

    /** 抽出一条消息里所有非空的 tool_call.id，按出现顺序返回。 */
    public static List<String> toolCallIds(JsonNode message) {
        List<String> ids = new ArrayList<>();
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray()) {
            for (JsonNode tc : toolCalls) {
                String id = tc.path("id").asText("");
                if (!id.isEmpty()) ids.add(id);
            }
        }
        return ids;
    }

    /**
     * 抽出一条消息里所有 tool_call 的函数名。
     * 这是最后兜底的命中维度——当 id、内容签名都不可靠时（比如流被中断、
     * arguments 还没拼完），至少按工具名能找到大概率正确的 reasoning。
     */
    public static List<String> toolCallNames(JsonNode message) {
        List<String> names = new ArrayList<>();
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray()) {
            for (JsonNode tc : toolCalls) {
                String name = tc.path("function").path("name").asText("");
                if (!name.isEmpty()) names.add(name);
            }
        }
        return names;
    }

    /**
     * 一条 assistant 消息的「整体签名」：
     * 由 content（去掉思考块后的纯文本）+ 标准化后的 tool_calls 数组共同决定。
     * 同一条逻辑上的消息，无论它来自缓存命中、来自 Cursor 重发，签名都一致。
     */
    public static String messageSignature(JsonNode message) {
        ObjectNode payload = JsonNodeFactory.instance.objectNode();
        String content = message.path("content").asText("");
        payload.put("content", content == null ? "" : content);
        ArrayNode toolCalls = payload.putArray("tool_calls");
        JsonNode rawCalls = message.path("tool_calls");
        if (rawCalls.isArray()) {
            for (JsonNode tc : rawCalls) {
                if (tc.isObject()) {
                    toolCalls.add(normalizeToolCall(tc));
                }
            }
        }
        return sha256Json(payload);
    }

    /**
     * 把一条消息压成「scope 计算用的最小骨架」：
     * 只保留 role、content、name、tool_call_id、prefix、tool_calls 这几个真正
     * 决定上下文语义的字段。其他字段（自带的 reasoning_content、metadata 等）
     * 不参与 scope 计算，避免不影响语义的字段抖动导致 scope 漂移。
     */
    public static ObjectNode canonicalScopeMessage(JsonNode message) {
        ObjectNode out = JsonNodeFactory.instance.objectNode();
        String role = message.path("role").asText(null);
        out.put("role", role);
        for (String key : new String[]{"content", "name", "tool_call_id", "prefix"}) {
            if (message.has(key)) {
                out.set(key, message.get(key));
            }
        }
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray() && toolCalls.size() > 0) {
            ArrayNode arr = out.putArray("tool_calls");
            for (JsonNode tc : toolCalls) {
                if (tc.isObject()) {
                    arr.add(normalizeToolCall(tc));
                }
            }
        }
        return out;
    }

    /**
     * 整段对话的 scope hash：把所有 prior_messages 全部规范化后一起 hash。
     *
     * <p>可选传入 namespace（通常是「base_url + 模型族 + thinking 配置 + auth 哈希」），
     * 这样不同 API key、不同模型族的对话即使内容一模一样，scope 也会区分开，
     * 避免缓存串台。
     */
    public static String conversationScope(List<JsonNode> messages, String namespace) {
        ArrayNode arr = JsonNodeFactory.instance.arrayNode();
        for (JsonNode m : messages) {
            arr.add(canonicalScopeMessage(m));
        }
        if (namespace != null && !namespace.isEmpty()) {
            ObjectNode wrap = JsonNodeFactory.instance.objectNode();
            wrap.put("namespace", namespace);
            wrap.set("messages", arr);
            return sha256Json(wrap);
        }
        return sha256Json(arr);
    }

    /**
     * 「轮次上下文签名」：从最后一个连续的 user 消息块开始往后所有非 system 消息的 hash。
     *
     * <p>设计意图：portable key（跨 scope 命中用的 key）需要一个粒度比 conversationScope
     * 更小、跨轮次更稳定的「轮次身份」，这样即使前面的历史被 Cursor 截断，
     * 只要最后一轮的「上下文 + 当前回答」结构还在，就能命中。
     *
     * <p>跳过开头的 system 消息：因为各种 IDE 工具栏注入的 system prompt 会随
     * 工具配置而抖动，把它们计入 hash 会导致 portable key 失效率飙升。
     */
    public static String turnContextSignature(List<JsonNode> priorMessages) {
        // 第一步：找最后一个 user 消息的位置。
        int lastUserIndex = -1;
        for (int i = priorMessages.size() - 1; i >= 0; i--) {
            if ("user".equals(priorMessages.get(i).path("role").asText(""))) {
                lastUserIndex = i;
                break;
            }
        }
        // 第二步：往前扩展到「最后一个连续 user 消息块」的起点
        // （Cursor 偶尔会发多个连续 user 消息，要全部纳入）。
        int startIndex = 0;
        if (lastUserIndex != -1) {
            startIndex = lastUserIndex;
            while (startIndex > 0 && "user".equals(priorMessages.get(startIndex - 1).path("role").asText(""))) {
                startIndex--;
            }
        }
        // 第三步：从 startIndex 起取所有非 system 消息，做 canonical 化后 hash。
        ArrayNode arr = JsonNodeFactory.instance.arrayNode();
        for (int i = startIndex; i < priorMessages.size(); i++) {
            JsonNode m = priorMessages.get(i);
            if ("system".equals(m.path("role").asText(""))) continue;
            arr.add(canonicalScopeMessage(m));
        }
        return sha256Json(arr);
    }

    /**
     * 递归地把 JsonNode 里的 object 字段名按字典序排列。
     * 数组保持原有顺序（数组顺序本身就是语义的一部分）。
     */
    private static JsonNode sortKeys(JsonNode node) {
        if (node == null || node.isNull()) return JsonNodeFactory.instance.nullNode();
        if (node.isObject()) {
            ObjectNode sorted = JsonNodeFactory.instance.objectNode();
            List<String> keys = new ArrayList<>();
            node.fieldNames().forEachRemaining(keys::add);
            keys.sort(String::compareTo);
            for (String key : keys) {
                sorted.set(key, sortKeys(node.get(key)));
            }
            return sorted;
        }
        if (node.isArray()) {
            ArrayNode arr = JsonNodeFactory.instance.arrayNode();
            for (JsonNode item : node) {
                arr.add(sortKeys(item));
            }
            return arr;
        }
        return node;
    }
}
