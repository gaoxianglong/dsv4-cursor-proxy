package com.proxy.deepseek.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

/**
 * 流式响应里某一个 choice（按 index 区分）的累加状态。
 *
 * <p>OpenAI 流式协议的特点：每个 SSE chunk 携带的是 delta（增量），
 * 同一个 choice 的 role / content / reasoning_content / tool_calls 会被切成
 * 任意多块陆续到达。这个类就是把这些增量"还原"回完整的一条 message，
 * 等流结束（或客户端中断）时再把完整内容写回缓存。
 *
 * <p>字段含义：
 * <ul>
 *   <li>{@code role} —— 通常是 "assistant"，但 delta 里可能补发；以最后一次为准</li>
 *   <li>{@code content} —— 累积的可见回答文本</li>
 *   <li>{@code reasoning} —— 累积的思考过程文本（thinking 模式才有）</li>
 *   <li>{@code hasReasoning} —— 是否至少出现过一次 reasoning_content delta，
 *       决定 toMessage 时要不要带这个字段</li>
 *   <li>{@code toolCalls} —— 按 tool_call 序号累加的工具调用结构</li>
 *   <li>{@code finishReason} —— 上游给出的结束原因（null 表示流还没真正结束）</li>
 * </ul>
 *
 * <p>这个类是 package-private 的，只给 {@link StreamAccumulator} 用。
 */
class StreamingChoice {

    String role = "assistant";
    final StringBuilder content = new StringBuilder();
    final StringBuilder reasoning = new StringBuilder();
    boolean hasReasoning = false;
    final List<ObjectNode> toolCalls = new ArrayList<>();
    String finishReason = null;

    /**
     * 把累积的状态拼成一条标准的 OpenAI message JSON。
     * 用于写入缓存（{@link com.proxy.deepseek.cache.ReasoningStore#storeAssistantMessage}）。
     *
     * <p>注意：reasoning_content 字段只有在 {@link #hasReasoning} 为 true 时才出现，
     * 否则一个空字符串的 reasoning_content 会让缓存命中逻辑出错（误以为有 reasoning）。
     */
    ObjectNode toMessage(ObjectMapper mapper) {
        ObjectNode m = mapper.createObjectNode();
        m.put("role", role);
        m.put("content", content.toString());
        if (hasReasoning) {
            m.put("reasoning_content", reasoning.toString());
        }
        if (!toolCalls.isEmpty()) {
            ArrayNode arr = m.putArray("tool_calls");
            for (ObjectNode tc : toolCalls) {
                arr.add(tc);
            }
        }
        return m;
    }

    /**
     * 判断累积到目前为止的 tool_calls 是否每一个都已经拿到了 id。
     *
     * <p>用途：流式响应中 tool_call.id 通常在 delta 流的早期就发完了，
     * 当 reasoning 也开始流入、且所有 tool_call 都有 id 时，
     * 缓存就可以以「准最终态」写入一份了——这样即使后续流被打断，
     * 下一轮也能按 tool_call.id 命中已收到的 reasoning，不至于完全丢失。
     */
    boolean allToolCallsHaveId() {
        if (toolCalls.isEmpty()) return false;
        for (ObjectNode tc : toolCalls) {
            JsonNode id = tc.get("id");
            if (id == null || !id.isTextual() || id.asText("").isEmpty()) return false;
        }
        return true;
    }
}
