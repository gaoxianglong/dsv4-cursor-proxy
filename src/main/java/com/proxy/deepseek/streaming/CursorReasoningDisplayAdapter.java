package com.proxy.deepseek.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * 流式响应「思考过程可视化」适配器。
 *
 * <p>问题背景：DeepSeek thinking 模式会同时流出 {@code reasoning_content}（思考过程）
 * 和 {@code content}（最终回答）两个独立字段。但 Cursor 这类 OpenAI 兼容客户端
 * 只渲染 {@code content}，看不到模型的思考过程，体验上和「啥也没干就吐答案」一样。
 *
 * <p>这个适配器的工作就是把 {@code reasoning_content} 在转发给客户端之前
 * 镜像合并到 {@code content} 里，外面包一层 markdown/HTML 标签：
 * <ul>
 *   <li>{@code collapsible=true}：用 {@code <details><summary>Thinking</summary>...</details>}，
 *       Cursor 渲染成可折叠的「思考」块，默认收起，点开可看；推荐</li>
 *   <li>{@code collapsible=false}：用 {@code <think>...</think>}，部分客户端会把这段灰色显示</li>
 * </ul>
 *
 * <p>合并是「按 chunk」流式做的：
 * <ol>
 *   <li>第一次看到某个 choice 的 reasoning chunk → 在前面插入开标签 {@code <details>}</li>
 *   <li>持续把 reasoning 塞进 content 字段</li>
 *   <li>第一次看到 content / tool_calls / finish_reason → 插入闭标签 {@code </details>}，
 *       然后正常的 content 接在后面</li>
 *   <li>把 delta 上的 reasoning_content 字段删掉，避免重复显示</li>
 * </ol>
 *
 * <p>由于流式有可能在「思考块还没闭合」时就突然结束（上游关闭、客户端断开），
 * {@link #flushChunk} 会兜底合成一个 chunk 把所有未闭合的 details 关掉，
 * 不然 Cursor UI 会一直显示「Thinking…」加载态卡住。
 *
 * <p>状态：{@link #openChoices} 记录哪些 choice 的思考块当前是「打开」状态；
 * {@link #lastChunkMetadata} 缓存最后一个 chunk 的 id/object/created，
 * 让兜底闭合 chunk 看起来跟正常 chunk 一致（同一个 stream id）。
 */
public class CursorReasoningDisplayAdapter {

    /** {@code <think>} 标签变体的开标签（不可折叠形态）。 */
    public static final String THINK_OPEN = "<think>\n";
    /** {@code <think>} 标签变体的闭标签。结尾两个换行是为了和后续 content 视觉分隔。 */
    public static final String THINK_CLOSE = "\n</think>\n\n";
    /** {@code <details>} 标签变体的开标签（可折叠形态，推荐）。 */
    public static final String DETAILS_OPEN = "<details>\n<summary>Thinking</summary>\n\n";
    /** {@code <details>} 标签变体的闭标签。 */
    public static final String DETAILS_CLOSE = "\n</details>\n\n";

    private final ObjectMapper mapper;

    /** 哪些 choice index 的思考块当前处于「已开标签、未闭合」状态。 */
    private final Set<Integer> openChoices = new HashSet<>();

    /** 缓存上一个 chunk 的 id/object/created，给 flushChunk 合成兜底 chunk 用。 */
    private final Map<String, Object> lastChunkMetadata = new HashMap<>();

    private final String blockStart;
    private final String blockEnd;

    public CursorReasoningDisplayAdapter(ObjectMapper mapper, boolean collapsible) {
        this.mapper = mapper;
        this.blockStart = collapsible ? DETAILS_OPEN : THINK_OPEN;
        this.blockEnd = collapsible ? DETAILS_CLOSE : THINK_CLOSE;
    }

    /**
     * 原地修改一个 SSE chunk：把 delta.reasoning_content 镜像进 delta.content，
     * 并按需补开/闭合标签；最后删掉 delta.reasoning_content 字段，避免客户端重复处理。
     *
     * <p>注意此方法直接 mutate 入参 chunk（避免每个 chunk 都做 deepCopy）。
     */
    public void rewriteChunk(ObjectNode chunk) {
        rememberMetadata(chunk);
        JsonNode choices = chunk.path("choices");
        if (!choices.isArray()) return;

        for (JsonNode raw : choices) {
            if (!raw.isObject()) continue;
            ObjectNode choice = (ObjectNode) raw;
            int index = choice.path("index").asInt(0);

            // 即使上游 chunk 没带 delta（比如最后一个只有 finish_reason 的 chunk），
            // 也补一个空 delta，保证后续逻辑统一。
            JsonNode deltaNode = choice.get("delta");
            ObjectNode delta;
            if (deltaNode == null || !deltaNode.isObject()) {
                delta = mapper.createObjectNode();
                choice.set("delta", delta);
            } else {
                delta = (ObjectNode) deltaNode;
            }

            // 第一步：本 chunk 是否带了 reasoning？带了的话需要拼到 mirrored 里。
            StringBuilder mirrored = new StringBuilder();
            JsonNode reasoningNode = delta.get("reasoning_content");
            if (reasoningNode != null && reasoningNode.isTextual() && !reasoningNode.asText("").isEmpty()) {
                if (!openChoices.contains(index)) {
                    // 这个 choice 第一次见到 reasoning：插入开标签，把它登记为「已打开」状态。
                    mirrored.append(blockStart);
                    openChoices.add(index);
                }
                mirrored.append(reasoningNode.asText());
            }

            // 第二步：判断是否该闭合「思考块」——
            // 任一条件成立就闭合：开始流真正的回答、开始流 tool_calls、收到 finish_reason。
            JsonNode existingContent = delta.get("content");
            JsonNode toolCalls = delta.get("tool_calls");
            JsonNode finishReason = choice.get("finish_reason");
            boolean shouldClose = openChoices.contains(index)
                    && (
                        (existingContent != null && existingContent.isTextual() && !existingContent.asText("").isEmpty())
                        || (toolCalls != null && toolCalls.isArray() && toolCalls.size() > 0)
                        || (finishReason != null && !finishReason.isNull())
                    );
            if (shouldClose) {
                mirrored.append(blockEnd);
                openChoices.remove(index);
            }

            // 本 chunk 既没 reasoning 也无需闭合，没有需要镜像的内容，原样跳过。
            if (mirrored.length() == 0) continue;

            // 第三步：如果 chunk 里本身也带了 content（罕见但合法：reasoning 和 content 同 chunk），
            // 把它接在 mirrored 后面。然后把整段写回 delta.content，并删掉 reasoning_content。
            if (existingContent != null && existingContent.isTextual()) {
                mirrored.append(existingContent.asText());
            }
            delta.put("content", mirrored.toString());
            delta.remove("reasoning_content");
        }
    }

    /**
     * 兜底闭合：上游流提前结束（没收到 finish_reason）但还有 choice 的思考块未闭合时，
     * 合成一个完整的 SSE chunk，给每个未闭合的 choice 发一段闭标签 content，
     * 让 Cursor UI 不会卡在「Thinking…」加载态。
     *
     * @param model 应该是 originalModel（客户端期望的 model 名）
     * @return null 表示没什么需要闭合的；否则返回可序列化的 chunk
     */
    public ObjectNode flushChunk(String model) {
        if (openChoices.isEmpty()) return null;

        ObjectNode chunk = mapper.createObjectNode();
        // 尽量复用上一个 chunk 的 stream metadata，让客户端把这条 chunk 视作同一个流的一部分。
        chunk.put("id", lastChunkMetadata.getOrDefault("id", "chatcmpl-reasoning-close").toString());
        chunk.put("object", lastChunkMetadata.getOrDefault("object", "chat.completion.chunk").toString());
        Object created = lastChunkMetadata.get("created");
        if (created instanceof Number n) {
            chunk.put("created", n.longValue());
        } else {
            chunk.put("created", Instant.now().getEpochSecond());
        }
        chunk.put("model", model);
        ArrayNode choices = chunk.putArray("choices");
        // TreeSet 保证 choice 顺序稳定，方便日志/重放对比。
        for (int index : new TreeSet<>(openChoices)) {
            ObjectNode choice = mapper.createObjectNode();
            choice.put("index", index);
            ObjectNode delta = choice.putObject("delta");
            delta.put("content", blockEnd);
            choice.putNull("finish_reason");
            choices.add(choice);
        }
        openChoices.clear();
        return chunk;
    }

    /** 把当前 chunk 的 stream metadata（id/object/created）记下来，给 flushChunk 备用。 */
    private void rememberMetadata(JsonNode chunk) {
        for (String key : new String[]{"id", "object", "created"}) {
            JsonNode value = chunk.get(key);
            if (value == null || value.isNull()) continue;
            if (value.isTextual()) {
                lastChunkMetadata.put(key, value.asText());
            } else if (value.isNumber()) {
                lastChunkMetadata.put(key, value.numberValue());
            }
        }
    }

    /**
     * 非流式响应的等价处理：在最终 message.content 之前，
     * 把 message.reasoning_content 完整折叠到 content 里去。
     *
     * <p>处理完后 reasoning_content 字段保留（便于后续缓存写入逻辑能看到），
     * 由调用方决定是否要从最终响应里再次清掉。
     */
    public static void foldReasoningIntoContent(ObjectNode response, boolean collapsible) {
        String start = collapsible ? DETAILS_OPEN : THINK_OPEN;
        String end = collapsible ? DETAILS_CLOSE : THINK_CLOSE;
        JsonNode choices = response.path("choices");
        if (!choices.isArray()) return;
        for (JsonNode rawChoice : choices) {
            if (!rawChoice.isObject()) continue;
            ObjectNode choice = (ObjectNode) rawChoice;
            JsonNode messageNode = choice.get("message");
            if (messageNode == null || !messageNode.isObject()) continue;
            ObjectNode message = (ObjectNode) messageNode;
            JsonNode reasoningNode = message.get("reasoning_content");
            if (reasoningNode == null || !reasoningNode.isTextual()) continue;
            String reasoning = reasoningNode.asText("");
            if (reasoning.isEmpty()) continue;
            String existing = message.path("content").asText("");
            message.put("content", start + reasoning + end + existing);
        }
    }
}
