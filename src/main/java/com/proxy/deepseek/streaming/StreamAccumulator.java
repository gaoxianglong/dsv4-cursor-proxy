package com.proxy.deepseek.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.proxy.deepseek.cache.ReasoningStore;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * SSE 流式响应的累加器。一边把 chunk 透传给客户端，
 * 一边按 choice index 把 delta（增量）累加成完整的消息状态，
 * 等流结束（或客户端中断）时把完整 reasoning_content 写入缓存。
 *
 * <p>设计目标：「即使流没正常走完 [DONE]，已经收到的 reasoning 也不能丢」。
 * 比如用户按 Stop 键中断、网络断开、上游异常关闭——这些场景下下一轮请求过来时，
 * 应该仍然能命中已有的部分 reasoning。
 *
 * <p>为此提供了两条写入路径：
 * <ul>
 *   <li>{@link #storeReasoning}：每个 choice 都按 final 阶段写一次。
 *       由 [DONE] 处理或 doOnError / doOnComplete 兜底逻辑调用，确保至少写一次。</li>
 *   <li>{@link #storeReadyReasoning}：每收到一个 chunk 就尝试性地写一次，
 *       但只在「choice 已 finish」或「reasoning 在流且所有 tool_call 都有 id」时触发。
 *       这是「准最终态」的快照——即使后续流被打断，靠这次已经写入的内容也能让下一轮命中。</li>
 * </ul>
 *
 * <p>{@link #storedStages} 用一个简单的「阶段 rank」机制保证：同一个 choice + scope
 * 已经按 final 写过了，就不会被 tool_call 阶段的写入覆盖回去。
 */
public class StreamAccumulator {

    private final ObjectMapper mapper;

    /** TreeMap 保证输出 messages() 时按 choice index 升序，便于日志稳定。 */
    private final TreeMap<Integer, StreamingChoice> choices = new TreeMap<>();

    /**
     * 记录每个 (choiceIndex, scope) 已经按哪个阶段写入过缓存：
     * {@code tool_call=1}、{@code final=2}。新的写入只能维持或升级阶段，不能降级。
     * 这避免了「先按 final 写过最终 reasoning，后续误把不完整的 tool_call 阶段写入覆盖回去」。
     */
    private final Map<String, Integer> storedStages = new HashMap<>();

    public StreamAccumulator(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * 吃掉一个 SSE chunk（已经被解析成 JsonNode），把里面的 delta 累加到对应 choice 上。
     * 单 chunk 里允许多条 choice（罕见但合法），按 index 分别处理。
     */
    public void ingestChunk(JsonNode chunk) {
        if (chunk == null) return;
        JsonNode choicesNode = chunk.path("choices");
        if (!choicesNode.isArray()) return;
        for (JsonNode raw : choicesNode) {
            if (!raw.isObject()) continue;
            int index = raw.path("index").asInt(0);
            StreamingChoice choice = choices.computeIfAbsent(index, k -> new StreamingChoice());

            // finish_reason 有些上游会在最后一个 chunk 单独发，此时 delta 可能是空对象。
            JsonNode finishReason = raw.get("finish_reason");
            if (finishReason != null && finishReason.isTextual()) {
                choice.finishReason = finishReason.asText();
            }

            JsonNode delta = raw.get("delta");
            if (delta == null || !delta.isObject()) continue;

            // role 通常只在第一个 chunk 里出现一次（"assistant"），后续 chunk 无 role 字段。
            JsonNode role = delta.get("role");
            if (role != null && role.isTextual() && !role.asText("").isEmpty()) {
                choice.role = role.asText();
            }
            // content / reasoning_content 都是字符串增量，直接拼接累加。
            JsonNode content = delta.get("content");
            if (content != null && content.isTextual()) {
                choice.content.append(content.asText());
            }
            JsonNode reasoning = delta.get("reasoning_content");
            if (reasoning != null && reasoning.isTextual()) {
                choice.hasReasoning = true;
                choice.reasoning.append(reasoning.asText());
            }
            // tool_calls 是「数组按 index 分别累加」的更复杂结构，单独处理。
            mergeToolCallDeltas(choice, delta.get("tool_calls"));
        }
    }

    /**
     * 把上游 delta.tool_calls（也是一个增量数组）合并进当前 choice 的累计 tool_calls。
     *
     * <p>OpenAI 流式协议规定每条 tool_call delta 都带一个 index 字段（从 0 开始），
     * 用于指明这是哪一个 tool_call 的增量；但实际中也碰到过缺 index 的上游，
     * 此时按「下一个新位置」处理，避免崩溃。
     *
     * <p>每个 tool_call 的字段累加规则：
     * <ul>
     *   <li>{@code id}：上游一般只发一次，看到非空就覆盖（实际上不会变）</li>
     *   <li>{@code type}：同上</li>
     *   <li>{@code function.name}：增量拼接（罕见情况下名字会被分多块发）</li>
     *   <li>{@code function.arguments}：增量拼接（这是最常见的分块字段，可能切到几十块）</li>
     * </ul>
     */
    private void mergeToolCallDeltas(StreamingChoice choice, JsonNode deltas) {
        if (deltas == null || !deltas.isArray()) return;
        for (JsonNode raw : deltas) {
            if (!raw.isObject()) continue;
            int index = raw.path("index").asInt(choice.toolCalls.size());
            // 自动扩容到 index：中间空位用占位 tool_call 填上，不然命中检查会崩。
            while (choice.toolCalls.size() <= index) {
                ObjectNode placeholder = mapper.createObjectNode();
                placeholder.put("type", "function");
                placeholder.putObject("function").put("name", "").put("arguments", "");
                choice.toolCalls.add(placeholder);
            }
            ObjectNode toolCall = choice.toolCalls.get(index);
            JsonNode id = raw.get("id");
            if (id != null && id.isTextual() && !id.asText("").isEmpty()) {
                toolCall.put("id", id.asText());
            }
            JsonNode type = raw.get("type");
            if (type != null && type.isTextual() && !type.asText("").isEmpty()) {
                toolCall.put("type", type.asText());
            }
            JsonNode fnDelta = raw.get("function");
            if (fnDelta == null || !fnDelta.isObject()) continue;
            ObjectNode fn = (ObjectNode) toolCall.path("function");
            if (fn.isMissingNode()) {
                // 占位创建里已经放了 function 节点，理论上不会走到这里；保险起见兜一下。
                fn = mapper.createObjectNode();
                fn.put("name", "").put("arguments", "");
                toolCall.set("function", fn);
            }
            JsonNode fnName = fnDelta.get("name");
            if (fnName != null && fnName.isTextual() && !fnName.asText("").isEmpty()) {
                String existing = fn.path("name").asText("");
                fn.put("name", existing.isEmpty() ? fnName.asText() : existing + fnName.asText());
            }
            JsonNode fnArgs = fnDelta.get("arguments");
            if (fnArgs != null && !fnArgs.isNull()) {
                String existing = fn.path("arguments").asText("");
                // 多数情况下是字符串增量；如果上游误发了 object，用 toString 兜底拼接。
                String more = fnArgs.isTextual() ? fnArgs.asText() : fnArgs.toString();
                fn.put("arguments", existing + more);
            }
        }
    }

    /**
     * 把所有 choice 都按「final 阶段」写入缓存。
     * 在 [DONE] 收到时、或流出错时调用，是「保底落库」入口。
     *
     * @return 实际写入的 key 总数（多个 choice、多种 key 派生加起来）
     */
    public int storeReasoning(ReasoningStore store,
                              String scope,
                              String cacheNamespace,
                              List<JsonNode> priorMessages) {
        int stored = 0;
        for (Map.Entry<Integer, StreamingChoice> entry : choices.entrySet()) {
            stored += storeChoice(entry.getKey(), entry.getValue(), store, scope, "final", cacheNamespace, priorMessages);
        }
        return stored;
    }

    /**
     * 「准最终态」尝试性写入，每收到一个 chunk 都可以调一次：
     * <ul>
     *   <li>若 choice 已经有 finish_reason → 按 final 阶段写（最权威）</li>
     *   <li>若 reasoning 在流、且所有 tool_call 都拿到了 id → 按 tool_call 阶段写
     *       （提前落库，防止后续断开导致丢失）</li>
     *   <li>其他情况不写，避免 churn</li>
     * </ul>
     */
    public int storeReadyReasoning(ReasoningStore store,
                                   String scope,
                                   String cacheNamespace,
                                   List<JsonNode> priorMessages) {
        int stored = 0;
        for (Map.Entry<Integer, StreamingChoice> entry : choices.entrySet()) {
            StreamingChoice c = entry.getValue();
            if (c.finishReason != null) {
                stored += storeChoice(entry.getKey(), c, store, scope, "final", cacheNamespace, priorMessages);
            } else if (c.hasReasoning && c.allToolCallsHaveId()) {
                stored += storeChoice(entry.getKey(), c, store, scope, "tool_call", cacheNamespace, priorMessages);
            }
        }
        return stored;
    }

    /**
     * 单 choice 的写入，带「阶段 rank」防降级保护。
     * 若同一个 (index, scope) 已经按高阶段写过，则忽略低阶段的写入请求。
     */
    private int storeChoice(int index,
                            StreamingChoice choice,
                            ReasoningStore store,
                            String scope,
                            String stage,
                            String cacheNamespace,
                            List<JsonNode> priorMessages) {
        Map<String, Integer> rank = Map.of("tool_call", 1, "final", 2);
        String key = index + "|" + scope;
        Integer prev = storedStages.get(key);
        if (prev != null && rank.getOrDefault(stage, 0) <= prev) {
            // 已经按更高（或同等）阶段写过，跳过——避免覆盖完整的 final 写入。
            return 0;
        }
        int stored = store.storeAssistantMessage(choice.toMessage(mapper), scope, cacheNamespace, priorMessages);
        if (stored > 0) {
            storedStages.put(key, rank.getOrDefault(stage, 0));
        }
        return stored;
    }
}
