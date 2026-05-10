package com.proxy.deepseek.transform;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.proxy.deepseek.cache.MessageSignature;
import com.proxy.deepseek.cache.ReasoningStore;
import com.proxy.deepseek.config.ProxyProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * 把 Cursor / 任意 OpenAI 兼容客户端发来的请求体，重写成 DeepSeek thinking 模式
 * 严格契约下能直接转发的形式。这是整个代理「翻译」上游的核心环节。
 *
 * <p>主要做这几件事：
 * <ol>
 *   <li><b>字段白名单过滤</b>：客户端常常会附带 OpenAI / 自家 IDE 私有字段
 *       （如 {@code parallel_tool_calls}、{@code cursor_*}、{@code metadata} 等），
 *       DeepSeek 在严格模式下会直接返回 400。这里只放行明确支持的字段，
 *       未知字段除非在「静默忽略」列表里，否则会打 warn 提醒。</li>
 *   <li><b>thinking + reasoning_effort 强制设置</b>：DeepSeek thinking 模式必须显式
 *       带 {@code thinking.type} 与 {@code reasoning_effort}，缺了就会退化为非 thinking。
 *       客户端不传时用配置的默认值兜底。</li>
 *   <li><b>tools / tool_choice 规整</b>：保证每个 tool 有 {@code type=function}，
 *       tool_call.arguments 一定是字符串，并把已废弃的 {@code functions} /
 *       {@code function_call} 老字段映射到新的 {@code tools} / {@code tool_choice}。</li>
 *   <li><b>messages 规范化</b>：处理多模态 content（数组 → 字符串）、
 *       function 角色映射到 tool、剥掉客户端注入的 {@code <think>} 块、
 *       按角色裁剪允许字段。</li>
 *   <li><b>reasoning_content 注入</b>：thinking 模式下，缺 reasoning_content 的
 *       assistant 消息会从缓存里查回来注入；如果缓存也没有就标记 missing 给上层处理。</li>
 *   <li><b>stream_options.include_usage 强制 true</b>：流式响应时上游不会主动给
 *       usage，只有显式打开这个开关才会附带，方便客户端统计。</li>
 *   <li><b>模型名重写</b>：客户端如果传了非 deepseek-* 的 model（比如 gpt-4o）
 *       会被改写为配置里的兜底 deepseek 模型，避免上游 400。</li>
 * </ol>
 *
 * <p>另一个不那么显眼的设计：{@link #prepare} 会做两次 messages 规范化：
 * <ul>
 *   <li>第一次「不查缓存」：拿到「修复前」的消息列表 + 对应 conversationScope，
 *       这份用作后续把响应里的 reasoning 写回缓存时的上下文身份。</li>
 *   <li>第二次「查缓存修复」：把缺 reasoning 的 assistant 消息注入回去，
 *       这份才真正发给上游。</li>
 * </ul>
 * 之所以分两份是因为：上游响应里新得到的 reasoning，要按「下一轮 Cursor 会发来什么」
 * 的视角去存 key，而不是按「我们给上游发了什么」的视角——下一轮 Cursor 发来的 assistant
 * 消息是缺 reasoning 的，它的 scope 只能用「修复前」算出来。
 */
@Component
public class RequestTransformer {

    private static final Logger log = LoggerFactory.getLogger(RequestTransformer.class);

    /**
     * 允许透传到 DeepSeek 的请求字段白名单。
     * 任何不在这里、也不在 {@link #SILENT_DROP_FIELDS} 里的字段都会被丢弃并打 warn。
     */
    private static final Set<String> SUPPORTED_REQUEST_FIELDS = Set.of(
            "model",
            "messages",
            "stream",
            "stream_options",
            "max_tokens",
            "response_format",
            "stop",
            "tools",
            "tool_choice",
            "thinking",
            "reasoning_effort",
            "temperature",
            "top_p",
            "presence_penalty",
            "frequency_penalty",
            "logprobs",
            "top_logprobs",
            // 下面这些是 OpenAI 标准字段，DeepSeek 即便不真用也至少不会因为它们 400。
            // 透传保持客户端 SDK 的一致性，少一些日志噪声。
            "user",
            "seed",
            "n",
            "logit_bias"
    );

    /**
     * 已知会从客户端发来、但 DeepSeek 不接受的「老字段 / 等价字段」。
     * 静默丢弃即可：这些字段会在下面被主动转换或单纯抛弃，不必再打 warn 干扰用户。
     */
    private static final Set<String> SILENT_DROP_FIELDS = Set.of(
            // 新版 OpenAI SDK 的 max_completion_tokens；DeepSeek 用 max_tokens，会在下面映射过去。
            "max_completion_tokens",
            // OpenAI 已废弃的 functions / function_call；下面会转成新版 tools / tool_choice。
            "functions",
            "function_call"
    );

    /** 一条 message 上所有可能保留的字段（其余字段一律剔除）。 */
    private static final Set<String> MESSAGE_FIELDS = Set.of(
            "role", "content", "name", "tool_call_id", "tool_calls", "reasoning_content", "prefix"
    );

    /**
     * 不同 role 在最终下发给上游时，允许保留的字段子集。
     * 例如 user 消息上即使带了 tool_calls，也会被剔除；
     * tool 消息只剩 role/content/tool_call_id；
     * 这样能避免客户端误传字段触发 DeepSeek 校验失败。
     */
    private static final Map<String, Set<String>> ROLE_MESSAGE_FIELDS = Map.of(
            "system", Set.of("role", "content", "name"),
            "user",   Set.of("role", "content", "name"),
            "assistant", Set.of("role", "content", "name", "tool_calls", "reasoning_content", "prefix"),
            "tool",   Set.of("role", "content", "tool_call_id")
    );

    /**
     * reasoning_effort 别名映射。
     * DeepSeek 实际只接受 high / max 两档；其余值（low / medium / 未知）一律抬到 high，
     * xhigh 抬到 max——保持配置友好的同时避免上游 400。
     */
    private static final Map<String, String> EFFORT_ALIASES = Map.of(
            "low", "high",
            "medium", "high",
            "high", "high",
            "max", "max",
            "xhigh", "max"
    );

    /**
     * 匹配 Cursor / 其他客户端在 assistant content 里附带的「思考块」标签：
     * <ul>
     *   <li>{@code <think>...</think>} 或 {@code <thinking>...</thinking>}</li>
     *   <li>{@code <details><summary>Thinking</summary>...</details>}</li>
     * </ul>
     * 这些块原本是给 UI 显示思考过程用的，不应该再回灌给模型当真实对话内容
     * （会让模型读到「上一次的思考」并产生混乱）。匹配后会从 content 里整段删掉。
     *
     * <p>正则末尾的 {@code \z} 是为了应对「流被截断、没拿到闭合标签」的情况——
     * 此时把从开标签到字符串末尾的内容视为思考块整段去掉。
     */
    private static final Pattern CURSOR_THINKING_BLOCK_RE = Pattern.compile(
            "(?is)(?:" +
            "<(?:think|thinking)\\b[^>]*>[\\s\\S]*?(?:</(?:think|thinking)>|\\z)" +
            "|" +
            "<details\\b[^>]*>\\s*<summary\\b[^>]*>\\s*Thinking\\s*</summary>[\\s\\S]*?(?:</details>|\\z)" +
            ")\\s*"
    );

    private final ObjectMapper mapper;
    private final ReasoningStore store;

    public RequestTransformer(ObjectMapper mapper, ReasoningStore store) {
        this.mapper = mapper;
        this.store = store;
    }

    /**
     * 主入口：把客户端原始请求体转换成可直接发往 DeepSeek 的 payload，
     * 并附带后续阶段所需的上下文（缓存 namespace、scope 等）。
     *
     * @param payloadNode    客户端原始请求体（必须是 JSON object）
     * @param props          运行时配置（thinking、reasoning_effort、模型 fallback 等）
     * @param authorization  完整的 Authorization header 值（用于 cacheNamespace 区分不同 API key）
     * @throws IllegalArgumentException payloadNode 不是 JSON object 时
     */
    public PreparedRequest prepare(JsonNode payloadNode,
                                   ProxyProperties props,
                                   String authorization) {
        if (payloadNode == null || !payloadNode.isObject()) {
            throw new IllegalArgumentException("Request body must be a JSON object");
        }
        ObjectNode incoming = (ObjectNode) payloadNode;

        // 1) 模型名重写：deepseek-* 透传，其余统一退到配置里的 fallback。
        String originalModel = incoming.path("model").asText(props.getUpstreamModel());
        String upstreamModel = upstreamModelFor(originalModel, props);

        // 2) 字段白名单过滤：拷一份纯净的 payload，避免污染原始入参。
        ObjectNode prepared = mapper.createObjectNode();
        List<String> droppedFields = new ArrayList<>();
        Iterator<Map.Entry<String, JsonNode>> it = incoming.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            String key = e.getKey();
            if (SUPPORTED_REQUEST_FIELDS.contains(key)) {
                prepared.set(key, e.getValue());
            } else if (!SILENT_DROP_FIELDS.contains(key)) {
                droppedFields.add(key);
            }
        }
        if (!droppedFields.isEmpty()) {
            droppedFields.sort(String::compareTo);
            log.warn("dropping unsupported request field(s): {}", String.join(", ", droppedFields));
        }
        // max_completion_tokens（新版 SDK）→ max_tokens（DeepSeek 接受的字段）。
        if (!prepared.has("max_tokens") && incoming.has("max_completion_tokens")) {
            prepared.set("max_tokens", incoming.get("max_completion_tokens"));
        }

        prepared.put("model", upstreamModel);

        // 3) 流式响应：强制打开 include_usage，否则上游不会随流附带 usage 数据。
        if (prepared.path("stream").asBoolean(false)) {
            JsonNode existing = prepared.get("stream_options");
            ObjectNode opts = (existing != null && existing.isObject())
                    ? ((ObjectNode) existing).deepCopy()
                    : mapper.createObjectNode();
            opts.put("include_usage", true);
            prepared.set("stream_options", opts);
        }

        // 4) tools 规整：优先用客户端给的 tools；如果只有老的 functions 字段，转换成新格式。
        if (prepared.has("tools") && prepared.get("tools").isArray()) {
            ArrayNode normalized = mapper.createArrayNode();
            for (JsonNode tool : prepared.get("tools")) {
                normalized.add(normalizeTool(tool));
            }
            prepared.set("tools", normalized);
        } else if (incoming.has("functions") && incoming.get("functions").isArray()) {
            ArrayNode normalized = mapper.createArrayNode();
            for (JsonNode fn : incoming.get("functions")) {
                normalized.add(legacyFunctionToTool(fn));
            }
            prepared.set("tools", normalized);
        }

        // tool_choice 同理：优先 tool_choice，否则把老的 function_call 转过去。
        if (prepared.has("tool_choice")) {
            JsonNode tc = normalizeToolChoice(prepared.get("tool_choice"));
            if (tc == null) {
                prepared.remove("tool_choice");
            } else {
                prepared.set("tool_choice", tc);
            }
        } else if (incoming.has("function_call")) {
            JsonNode tc = convertFunctionCall(incoming.get("function_call"));
            if (tc != null) {
                prepared.set("tool_choice", tc);
            }
        }

        // 5) thinking + reasoning_effort：强制按配置写入。
        // DeepSeek thinking 模式下这两个字段缺了任何一个都可能触发奇怪行为。
        ObjectNode thinking = mapper.createObjectNode();
        thinking.put("type", props.getThinking());
        prepared.set("thinking", thinking);
        boolean thinkingEnabled = props.isThinkingEnabled();
        boolean thinkingDisabled = props.isThinkingDisabled();
        if (thinkingEnabled) {
            prepared.put("reasoning_effort", normalizeReasoningEffort(props.getReasoningEffort()));
        } else {
            // 禁用 thinking 时不应带 reasoning_effort，否则上游会按 thinking 解析。
            prepared.remove("reasoning_effort");
        }

        // 6) 计算缓存 namespace。包含：base_url + 模型族 + thinking 配置 + Authorization 哈希。
        // 同一个 API key 才能复用缓存，换 key 自动隔离，避免泄露别人的 reasoning。
        String cacheNamespace = reasoningCacheNamespace(props, upstreamModel,
                prepared.path("thinking"), prepared.path("reasoning_effort"), authorization);

        ArrayNode incomingMessages = (incoming.path("messages").isArray())
                ? (ArrayNode) incoming.path("messages")
                : mapper.createArrayNode();

        // 7) 第一遍规范化（不查缓存）：得到「修复前」的消息列表 + 对应 scope。
        // 这份的用途：上游响应里新得到的 reasoning，要按这份的 scope 写回缓存——
        // 因为下一轮 Cursor 发来的请求里 assistant 消息也是缺 reasoning 的，
        // 它算出的 scope 只能匹配「修复前」的版本。
        NormalizeResult preRepair = normalizeMessages(
                incomingMessages,
                /*store=*/ null,
                cacheNamespace,
                /*repairReasoning=*/ false,
                /*keepReasoning=*/ !thinkingDisabled
        );
        List<JsonNode> recordResponseMessages = preRepair.messages;
        String recordResponseScope = MessageSignature.conversationScope(recordResponseMessages, cacheNamespace);

        // 8) 第二遍规范化（配合缓存修复）：缺 reasoning 的 assistant 消息从缓存查回来注入。
        // 这份才是真正发给上游的消息列表。
        NormalizeResult repair = normalizeMessages(
                incomingMessages,
                store,
                cacheNamespace,
                /*repairReasoning=*/ thinkingEnabled,
                /*keepReasoning=*/ !thinkingDisabled
        );

        ArrayNode upstreamMessages = mapper.createArrayNode();
        for (JsonNode m : repair.messages) {
            upstreamMessages.add(m);
        }
        prepared.set("messages", upstreamMessages);

        return new PreparedRequest(
                prepared,
                originalModel,
                upstreamModel,
                cacheNamespace,
                repair.patchedCount,
                repair.missingCount,
                recordResponseMessages,
                recordResponseScope
        );
    }

    /* ---------------- 模型名重写 + 缓存 namespace ---------------- */

    /**
     * 保证发给上游的 model 一定是 deepseek-* 开头。
     * 客户端如果配错了 base url 或者通用调用时随手发了个 gpt-4o 之类的名字，
     * 这里会把它重写为配置里的兜底（默认 deepseek-v4-pro），避免上游直接 400。
     */
    public static String upstreamModelFor(String originalModel, ProxyProperties props) {
        if (originalModel != null && originalModel.startsWith("deepseek-")) {
            return originalModel;
        }
        log.warn("rewriting non-DeepSeek model {} to fallback {}", originalModel, props.getUpstreamModel());
        return props.getUpstreamModel();
    }

    /**
     * 把具体的 deepseek 模型映射到「reasoning 行为相同的家族」。
     * 当前 v4-pro 和 v4-flash 共用 v4 reasoning，所以缓存可以共享，
     * namespace 用 family 而非具体模型名计算。
     */
    public static String reasoningModelFamily(String upstreamModel) {
        if ("deepseek-v4-pro".equals(upstreamModel) || "deepseek-v4-flash".equals(upstreamModel)) {
            return "deepseek-v4";
        }
        return upstreamModel;
    }

    /**
     * reasoning_effort 别名映射。配置允许 low/medium/high/max/xhigh，但 DeepSeek
     * 实际只接受 high / max。任何未知值都退化为 high，保证安全。
     */
    public static String normalizeReasoningEffort(String value) {
        if (value == null) return "high";
        return EFFORT_ALIASES.getOrDefault(value.trim().toLowerCase(), "high");
    }

    /**
     * 计算用于缓存隔离的 namespace。
     *
     * <p>把以下因素哈希成一个稳定字符串：
     * <ul>
     *   <li>{@code base_url}：换上游地址自动隔离</li>
     *   <li>{@code model family}：v4 / v3 / reasoner 等不通用的 reasoning 体系隔离</li>
     *   <li>{@code thinking 配置}：开启/关闭 thinking 的缓存不能混用</li>
     *   <li>{@code reasoning_effort}：高强度产生的 reasoning 内容跟低强度不一样</li>
     *   <li>{@code Authorization 的 SHA-256}：不同账号的 reasoning 不能互相泄露</li>
     * </ul>
     */
    public String reasoningCacheNamespace(ProxyProperties props,
                                          String upstreamModel,
                                          JsonNode thinking,
                                          JsonNode reasoningEffort,
                                          String authorization) {
        String authHash = "";
        if (authorization != null && !authorization.isEmpty()) {
            try {
                MessageDigest digest = MessageDigest.getInstance("SHA-256");
                authHash = HexFormat.of().formatHex(digest.digest(authorization.getBytes(StandardCharsets.UTF_8)));
            } catch (Exception ignore) {
                // SHA-256 在标准 JDK 一定存在，这里仅做防御。
                authHash = "";
            }
        }
        // TreeMap 保证字段升序，写出来的 JSON 字符串稳定，hash 才稳定。
        TreeMap<String, Object> payload = new TreeMap<>();
        payload.put("base_url", props.getBaseUrl());
        payload.put("model", reasoningModelFamily(upstreamModel));
        payload.put("thinking", thinking == null || thinking.isMissingNode() || thinking.isNull()
                ? null : mapper.convertValue(thinking, Object.class));
        payload.put("reasoning_effort", reasoningEffort == null || reasoningEffort.isMissingNode() || reasoningEffort.isNull()
                ? null : reasoningEffort.asText(null));
        payload.put("authorization_hash", authHash);
        try {
            return MessageSignature.sha256(mapper.writeValueAsString(payload));
        } catch (Exception e) {
            return MessageSignature.sha256(payload.toString());
        }
    }

    /* ---------------- messages 规范化 ---------------- */

    /** 一次 normalizeMessages 的产物：归一化后的消息列表 + 修复/缺失统计。 */
    public static class NormalizeResult {
        public final List<JsonNode> messages;
        public final int patchedCount;   // 从缓存查回并注入的 assistant 条数
        public final int missingCount;   // 需要 reasoning 但缓存也没有的 assistant 条数
        public NormalizeResult(List<JsonNode> messages, int patched, int missing) {
            this.messages = messages;
            this.patchedCount = patched;
            this.missingCount = missing;
        }
    }

    /**
     * 对整段 messages 数组做规范化。
     *
     * @param messages         客户端原始 messages 数组
     * @param lookupStore      用于查 reasoning_content 的缓存，传 null 则不查（即「不修复」模式）
     * @param cacheNamespace   缓存 namespace（计算 portable key 用）
     * @param repairReasoning  是否对缺 reasoning 的 assistant 消息走缓存修复
     * @param keepReasoning    是否保留消息上已有的 reasoning_content（thinking 模式开时为 true）
     */
    public NormalizeResult normalizeMessages(ArrayNode messages,
                                             ReasoningStore lookupStore,
                                             String cacheNamespace,
                                             boolean repairReasoning,
                                             boolean keepReasoning) {
        List<JsonNode> normalized = new ArrayList<>();
        int patched = 0;
        int missing = 0;
        for (int i = 0; i < messages.size(); i++) {
            JsonNode original = messages.get(i);
            // 注意 priorMessages 传的是「已经规范化过的前 i 条」，这跟未规范化的版本会有差异
            // （比如 content 数组扁平化），但 scope 计算只看规范化后形态，所以这是对的。
            NormalizedMessage nm = normalizeMessage(
                    original, lookupStore, normalized, cacheNamespace, repairReasoning, keepReasoning);
            normalized.add(nm.message);
            if (nm.patched) patched++;
            if (nm.missing) missing++;
        }
        return new NormalizeResult(normalized, patched, missing);
    }

    /** 单条消息规范化的中间产物。 */
    private static class NormalizedMessage {
        ObjectNode message;
        boolean patched;   // 这条消息是否从缓存查回 reasoning 并注入
        boolean missing;   // 这条消息缺 reasoning 但缓存也没查到
    }

    /**
     * 单条消息规范化，集中处理：字段裁剪、role 映射、content 扁平化、
     * 思考块剥离、tool_calls 标准化、reasoning_content 修复、按角色二次过滤。
     */
    private NormalizedMessage normalizeMessage(JsonNode rawMessage,
                                               ReasoningStore lookupStore,
                                               List<JsonNode> priorMessages,
                                               String cacheNamespace,
                                               boolean repairReasoning,
                                               boolean keepReasoning) {
        NormalizedMessage out = new NormalizedMessage();
        ObjectNode normalized = mapper.createObjectNode();
        if (rawMessage == null || !rawMessage.isObject()) {
            // 客户端传了非法消息（null / string / array），尽力兜成 user 文本消息，避免整请求失败。
            normalized.put("role", "user");
            normalized.put("content", rawMessage == null ? "" : rawMessage.asText(""));
            out.message = normalized;
            return out;
        }
        // 第一道过滤：只保留消息上允许的字段，丢掉客户端塞的私有字段。
        Iterator<Map.Entry<String, JsonNode>> it = rawMessage.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            if (MESSAGE_FIELDS.contains(e.getKey())) {
                normalized.set(e.getKey(), e.getValue());
            }
        }
        // role 兜底：缺 role 当 user；老的 function role 等同于 tool。
        String role = normalized.path("role").asText("user");
        if ("function".equals(role)) role = "tool";
        normalized.put("role", role);

        // content 处理：
        // - 多模态格式（数组）扁平化为字符串
        // - 缺 content 的常规角色补一个空字符串（DeepSeek 不接受缺字段）
        if (normalized.has("content")) {
            String text = extractTextContent(normalized.get("content"));
            normalized.put("content", text == null ? "" : text);
        } else if (Set.of("assistant", "tool", "system", "user").contains(role)) {
            normalized.put("content", "");
        }

        // assistant 的 content 里如果带了 <think>/<details> 块，剥掉——
        // 这是给 UI 看的展示物，回灌给模型会让它读到自己的旧思考。
        if ("assistant".equals(role) && normalized.path("content").isTextual()) {
            String stripped = stripCursorThinkingBlocks(normalized.path("content").asText(""));
            normalized.put("content", stripped);
        }

        // tool_calls 标准化：保证字段顺序、arguments 一定是字符串。
        if (normalized.has("tool_calls") && normalized.get("tool_calls").isArray()) {
            ArrayNode arr = mapper.createArrayNode();
            for (JsonNode tc : normalized.get("tool_calls")) {
                arr.add(MessageSignature.normalizeToolCall(tc));
            }
            normalized.set("tool_calls", arr);
        }

        // assistant 的 reasoning_content 修复逻辑。
        if ("assistant".equals(role)) {
            if (!keepReasoning) {
                // 非 thinking 模式：reasoning_content 不应该出现，统一剔除。
                normalized.remove("reasoning_content");
            } else if (repairReasoning) {
                JsonNode reasoning = normalized.get("reasoning_content");
                boolean hasReasoning = reasoning != null && reasoning.isTextual();
                if (!hasReasoning) {
                    // 客户端没带 reasoning_content（典型 Cursor 场景），尝试从缓存查回。
                    normalized.remove("reasoning_content");
                    boolean needsReasoning = assistantNeedsReasoningForToolContext(normalized, priorMessages);
                    if (needsReasoning && lookupStore != null) {
                        String scope = MessageSignature.conversationScope(priorMessages, cacheNamespace);
                        String restored = lookupStore.lookupForMessage(normalized, scope, cacheNamespace, priorMessages);
                        if (restored != null) {
                            normalized.put("reasoning_content", restored);
                            out.patched = true;
                            // 命中后顺手回填 portable key，下一轮哪怕 scope 又变了也能命中。
                            lookupStore.backfillPortableAliases(normalized, restored, cacheNamespace, priorMessages);
                        } else {
                            // 缓存也没有，标记 missing 让上层决定是否走 recovery / 拒绝。
                            out.missing = true;
                        }
                    } else if (needsReasoning) {
                        out.missing = true;
                    }
                }
            }
        }

        // 第二道过滤：按 role 允许的字段子集做最终裁剪。
        Set<String> allowed = ROLE_MESSAGE_FIELDS.getOrDefault(role, MESSAGE_FIELDS);
        ObjectNode filtered = mapper.createObjectNode();
        Iterator<Map.Entry<String, JsonNode>> fit = normalized.fields();
        while (fit.hasNext()) {
            Map.Entry<String, JsonNode> e = fit.next();
            if (allowed.contains(e.getKey())) {
                filtered.set(e.getKey(), e.getValue());
            }
        }
        out.message = filtered;
        return out;
    }

    /**
     * 判断一条 assistant 消息是不是「真的需要」reasoning_content。
     *
     * <p>只有两种情况是真正需要的：
     * <ol>
     *   <li>这条消息自己带了 tool_calls（即使是空的也算，因为它是工具调用回合的产物）</li>
     *   <li>它的紧邻上文里有 tool 角色的消息（说明在 tool→assistant→tool→assistant 链上）</li>
     * </ol>
     * 其他情况下（比如纯文本对话、回答用户问题），即使 reasoning 缺了也不会触发上游报错，
     * 不必走查缓存的开销。
     *
     * <p>查找停止条件：遇到 user / system 消息说明已经穿出了当前 tool 回合，提前 break。
     */
    private static boolean assistantNeedsReasoningForToolContext(JsonNode message, List<JsonNode> priorMessages) {
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray() && toolCalls.size() > 0) return true;
        for (int i = priorMessages.size() - 1; i >= 0; i--) {
            String r = priorMessages.get(i).path("role").asText("");
            if ("tool".equals(r)) return true;
            if ("user".equals(r) || "system".equals(r)) return false;
        }
        return false;
    }

    /* ---------------- 给测试 / streaming 复用的工具方法 ---------------- */

    /**
     * 把一条 message 的 content 扁平化为单一字符串，处理三种形态：
     * <ul>
     *   <li>字符串：直接返回</li>
     *   <li>数组（多模态格式 {@code [{type:"text", text:"..."}, {type:"image_url", ...}]}）：
     *       提取所有 text/input_text 的文本拼接，非文本部分用占位符标注；
     *       数组里的纯字符串直接拼。</li>
     *   <li>对象 / 其他：用 toString 兜底</li>
     * </ul>
     * 之所以拍扁是因为 DeepSeek 不支持多模态，content 必须是纯字符串。
     *
     * @return null 仅当输入也是 null/JSON null 时；其他情况一定返回非 null 字符串
     */
    public static String extractTextContent(JsonNode content) {
        if (content == null || content.isNull()) return null;
        if (content.isTextual()) return content.asText();
        if (content.isArray()) {
            StringBuilder sb = new StringBuilder();
            for (JsonNode item : content) {
                if (item == null || item.isNull()) continue;
                if (item.isTextual()) {
                    appendWithNewline(sb, item.asText());
                    continue;
                }
                if (!item.isObject()) {
                    appendWithNewline(sb, item.toString());
                    continue;
                }
                String type = item.path("type").asText("");
                JsonNode textNode = item.has("text") ? item.get("text") :
                        (item.has("content") ? item.get("content") : null);
                if ((type.equals("text") || type.equals("input_text")) && textNode != null && textNode.isTextual()) {
                    appendWithNewline(sb, textNode.asText());
                } else if (textNode != null && textNode.isTextual()) {
                    // 兜底：item 没有标准 type 但有 text 字段，按文本对待。
                    appendWithNewline(sb, textNode.asText());
                } else if (!type.isEmpty()) {
                    // 非文本类型（image_url / file 等）：留个占位符，让模型至少知道这里有东西。
                    appendWithNewline(sb, "[" + type + " omitted by DeepSeek text proxy]");
                }
            }
            return sb.toString();
        }
        if (content.isObject() || content.isArray()) {
            return content.toString();
        }
        return content.asText("");
    }

    private static void appendWithNewline(StringBuilder sb, String text) {
        if (text == null || text.isEmpty()) return;
        if (sb.length() > 0) sb.append('\n');
        sb.append(text);
    }

    /**
     * 剥掉 assistant content 里的思考块标签段（{@code <think>...</think>}、
     * {@code <details><summary>Thinking</summary>...</details>}），并把开头连续的换行去掉。
     * 详细规则见 {@link #CURSOR_THINKING_BLOCK_RE}。
     */
    public static String stripCursorThinkingBlocks(String content) {
        if (content == null) return "";
        String stripped = CURSOR_THINKING_BLOCK_RE.matcher(content).replaceAll("");
        // 单独把开头的 \r\n 都去掉：思考块通常占一整段，剥掉后开头会留一堆空行，影响 hash 与可读性。
        int idx = 0;
        while (idx < stripped.length() && (stripped.charAt(idx) == '\r' || stripped.charAt(idx) == '\n')) {
            idx++;
        }
        return idx == 0 ? stripped : stripped.substring(idx);
    }

    /**
     * 规整一个 tool 定义：保证有 type=function 字段。
     * 输入完全非法时返回一个空函数占位，避免抛异常导致整个请求失败。
     */
    public ObjectNode normalizeTool(JsonNode tool) {
        if (tool == null || !tool.isObject()) {
            ObjectNode t = mapper.createObjectNode();
            t.put("type", "function");
            ObjectNode fn = t.putObject("function");
            fn.put("name", "");
            fn.put("description", "");
            fn.set("parameters", mapper.createObjectNode());
            return t;
        }
        ObjectNode normalized = ((ObjectNode) tool).deepCopy();
        if (!normalized.has("type") || !normalized.get("type").isTextual() || normalized.get("type").asText("").isEmpty()) {
            normalized.put("type", "function");
        }
        return normalized;
    }

    /**
     * 把已废弃的 OpenAI {@code functions} 数组里的一项，包成新版 tools 元素：
     * {@code {type: "function", function: {...}}}。
     */
    public ObjectNode legacyFunctionToTool(JsonNode function) {
        ObjectNode t = mapper.createObjectNode();
        t.put("type", "function");
        if (function != null && function.isObject()) {
            t.set("function", function);
        } else {
            t.set("function", mapper.createObjectNode());
        }
        return t;
    }

    /**
     * 把已废弃的 {@code function_call} 字段值翻译成新版 {@code tool_choice}：
     * <ul>
     *   <li>"auto" / "none" / "required" 这三个特殊字符串原样保留</li>
     *   <li>{@code {name: "fn"}} 形态的对象包成 {@code {type: "function", function: {name}}}</li>
     *   <li>其他形态返回 null（让上层把 tool_choice 字段整个去掉）</li>
     * </ul>
     */
    public JsonNode convertFunctionCall(JsonNode functionCall) {
        if (functionCall == null || functionCall.isNull()) return null;
        if (functionCall.isTextual()) {
            String s = functionCall.asText();
            if (Set.of("auto", "none", "required").contains(s)) {
                return functionCall;
            }
            return null;
        }
        if (functionCall.isObject() && functionCall.has("name")) {
            ObjectNode out = mapper.createObjectNode();
            out.put("type", "function");
            ObjectNode fn = out.putObject("function");
            fn.put("name", functionCall.get("name").asText(""));
            return out;
        }
        return null;
    }

    /**
     * 规整 tool_choice 字段，确保格式被 DeepSeek 接受：
     * <ul>
     *   <li>"auto" / "none" / "required" 字符串原样保留，其他字符串返回 null（让上层移除字段）</li>
     *   <li>显式 function 选择形态（{type:"function", function:{name}}）只保留 name，去掉其他干扰字段</li>
     *   <li>其他对象原样透传，让上游自行校验</li>
     * </ul>
     */
    public JsonNode normalizeToolChoice(JsonNode toolChoice) {
        if (toolChoice == null || toolChoice.isNull()) return null;
        if (toolChoice.isTextual()) {
            String s = toolChoice.asText();
            return Set.of("auto", "none", "required").contains(s) ? toolChoice : null;
        }
        if (toolChoice.isObject()) {
            String type = toolChoice.path("type").asText("");
            if ("function".equals(type)) {
                JsonNode fn = toolChoice.path("function");
                if (fn.isObject() && fn.has("name")) {
                    ObjectNode out = mapper.createObjectNode();
                    out.put("type", "function");
                    ObjectNode fnOut = out.putObject("function");
                    fnOut.put("name", fn.get("name").asText(""));
                    return out;
                }
            }
            return toolChoice;
        }
        return toolChoice;
    }
}
