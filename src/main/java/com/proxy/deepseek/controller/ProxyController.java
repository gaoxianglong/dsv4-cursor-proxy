package com.proxy.deepseek.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.proxy.deepseek.cache.ReasoningStore;
import com.proxy.deepseek.config.ProxyProperties;
import com.proxy.deepseek.streaming.CursorReasoningDisplayAdapter;
import com.proxy.deepseek.streaming.StreamAccumulator;
import com.proxy.deepseek.transform.PreparedRequest;
import com.proxy.deepseek.transform.RequestTransformer;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.reactive.function.client.WebClient;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * 代理对外暴露的 HTTP 入口。提供和 OpenAI 一致的端点，让 Cursor 等客户端可以无缝接入：
 *
 * <ul>
 *   <li>{@code GET /healthz}, {@code GET /v1/healthz} —— 健康检查</li>
 *   <li>{@code GET /models}, {@code GET /v1/models} —— 模型列表（固定返回 deepseek-v4-pro / v4-flash）</li>
 *   <li>{@code POST /chat/completions}, {@code POST /v1/chat/completions} —— 主入口，
 *       支持流式（{@code stream=true}）和非流式两种</li>
 *   <li>{@code OPTIONS /chat/completions} —— CORS 预检（仅在 cors=true 时有意义）</li>
 * </ul>
 *
 * <p>请求处理的总流程：
 * <ol>
 *   <li>解析 Authorization → 拿不到 401</li>
 *   <li>解析 JSON body → 失败 400</li>
 *   <li>调用 {@link RequestTransformer#prepare} 把请求转成 DeepSeek 严格契约</li>
 *   <li>根据 stream 字段分流到 {@link #handleStreaming} 或 {@link #handleNonStreaming}</li>
 *   <li>响应里把 model 字段换回客户端原始的 model 名（避免有些客户端做严格校验）</li>
 *   <li>响应里的 reasoning_content 一边写回缓存（下一轮命中用），
 *       一边按 displayReasoning 配置镜像到 content 里给 UI 看</li>
 * </ol>
 *
 * <p>整段日志用 {@code ┌ ├ └} 这套 box-drawing 字符做缩进，每个请求的生命周期一目了然。
 */
@RestController
public class ProxyController {

    private static final Logger log = LoggerFactory.getLogger(ProxyController.class);

    private final WebClient webClient;
    private final ObjectMapper mapper;
    private final ReasoningStore store;
    private final RequestTransformer transformer;
    private final ProxyProperties props;

    public ProxyController(WebClient webClient,
                           ObjectMapper mapper,
                           ReasoningStore store,
                           RequestTransformer transformer,
                           ProxyProperties props) {
        this.webClient = webClient;
        this.mapper = mapper;
        this.store = store;
        this.transformer = transformer;
        this.props = props;
    }

    /* ---------------- 健康检查 + 模型列表 ---------------- */

    /** 简单健康检查，给隧道 / k8s liveness probe 用。 */
    @GetMapping({"/healthz", "/v1/healthz"})
    public Map<String, Object> healthz() {
        return Map.of("ok", true);
    }

    /**
     * 模型列表。Cursor 启动时会调用这个端点确认可用模型，
     * 这里固定返回 fallback 模型 + 两个常用 deepseek 模型，去重保证不重复。
     */
    @GetMapping({"/models", "/v1/models"})
    public ObjectNode listModels() {
        long created = Instant.now().getEpochSecond();
        ObjectNode out = mapper.createObjectNode();
        out.put("object", "list");
        ArrayNode data = out.putArray("data");
        // LinkedHashSet 既保留插入顺序又能去重，避免 fallback 和硬编码列表里有重复 id。
        LinkedHashSet<String> ids = new LinkedHashSet<>();
        ids.add(props.getUpstreamModel());
        ids.add("deepseek-v4-pro");
        ids.add("deepseek-v4-flash");
        for (String id : ids) {
            ObjectNode m = mapper.createObjectNode();
            m.put("id", id);
            m.put("object", "model");
            m.put("created", created);
            m.put("owned_by", "deepseek");
            data.add(m);
        }
        return out;
    }

    /** OPTIONS 预检：浏览器跨域时会先打这个端点，回 204 + CORS 头即可。 */
    @RequestMapping(value = {"/v1/chat/completions", "/chat/completions"},
            method = {RequestMethod.OPTIONS},
            produces = MediaType.APPLICATION_JSON_VALUE)
    public void preflight(HttpServletResponse response) {
        applyCorsHeaders(response);
        response.setStatus(204);
    }

    /* ---------------- chat completions 主入口 ---------------- */

    /**
     * Chat Completions 主入口。同时映射 {@code /chat/completions} 和 {@code /v1/chat/completions}，
     * 这样客户端无论用「带 v1」还是「不带 v1」的 base URL 都能命中。
     *
     * <p>用 {@code @RequestBody String} 而不是 {@code JsonNode}：自己解析能更精准地控制错误处理
     * （区分「JSON 不合法」与「不是 object」两种情况）。
     */
    @PostMapping(value = {"/v1/chat/completions", "/chat/completions"})
    public void chatCompletions(@RequestBody String rawBody,
                                HttpServletRequest request,
                                HttpServletResponse response) throws IOException {
        applyCorsHeaders(response);
        String authorization = readAuthorizationHeader(request);
        if (authorization == null) {
            sendJsonError(response, 401, "Missing Authorization bearer token");
            return;
        }

        ObjectNode incoming;
        try {
            JsonNode parsed = mapper.readTree(rawBody);
            if (parsed == null || !parsed.isObject()) {
                sendJsonError(response, 400, "Request body must be a JSON object");
                return;
            }
            incoming = (ObjectNode) parsed;
        } catch (Exception e) {
            sendJsonError(response, 400, "Invalid JSON: " + e.getMessage());
            return;
        }

        PreparedRequest prepared;
        try {
            prepared = transformer.prepare(incoming, props, authorization);
        } catch (IllegalArgumentException e) {
            sendJsonError(response, 400, e.getMessage());
            return;
        }

        // 入站日志：用 ┌ 表示请求生命周期开始，后续各阶段用 ├，结束用 └。
        log.info("┌ request model={} effort={} messages={}",
                prepared.originalModel(),
                props.getReasoningEffort(),
                prepared.payload().path("messages").size());
        log.info("├ context patched_reasoning={} missing_reasoning={}",
                prepared.patchedReasoningMessages(),
                prepared.missingReasoningMessages());

        boolean stream = prepared.isStream();
        if (stream) {
            handleStreaming(prepared, authorization, response);
        } else {
            handleNonStreaming(prepared, authorization, response);
        }
    }

    /* ---------------- 非流式 ---------------- */

    /**
     * 非流式请求处理：发到上游、整体读响应、改写 model 字段、镜像 reasoning，回写客户端。
     */
    private void handleNonStreaming(PreparedRequest prepared,
                                    String authorization,
                                    HttpServletResponse response) throws IOException {
        String body;
        try {
            body = mapper.writeValueAsString(prepared.payload());
        } catch (Exception e) {
            sendJsonError(response, 500, "Failed to serialize upstream request: " + e.getMessage());
            return;
        }

        long t0 = System.currentTimeMillis();
        log.info("├ upstream → POST {}/chat/completions  body_size={}KB", props.getBaseUrl(), body.length() / 1024);

        // 关键：ClientResponse 的 body 必须在 exchangeToMono 的 lambda 里消费掉。
        // 如果在外面 .block() 拿到 ClientResponse 之后再调 .bodyToMono(...)，
        // Reactor 已经在 lambda 返回前把 body 流释放了，外面拿到的是空字符串——
        // 表象就是「上游 status=200，但 body 为空」，且没有任何报错。这是踩过的坑。
        UpstreamResult result;
        try {
            result = webClient.post()
                    .uri("/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, authorization)
                    .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                    .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                    // identity 编码强制关闭压缩，避免后续 SSE 流解析时被 gzip 干扰
                    // （非流式其实无所谓，统一一下方便排查）。
                    .header(HttpHeaders.ACCEPT_ENCODING, "identity")
                    .bodyValue(body)
                    .exchangeToMono(cr -> cr.bodyToMono(String.class)
                            .defaultIfEmpty("")
                            .map(b -> new UpstreamResult(cr.statusCode(), b)))
                    .block();
        } catch (Exception e) {
            log.error("├ upstream call failed: {}", e.toString());
            sendJsonError(response, 502, "Upstream call failed: " + e.getMessage());
            return;
        }
        if (result == null) {
            sendJsonError(response, 502, "No response from upstream");
            return;
        }
        HttpStatusCode statusCode = result.status();
        String responseBody = result.body();
        log.info("├ upstream ← status={}  ttfb={}ms  body={}KB",
                statusCode.value(), System.currentTimeMillis() - t0,
                responseBody == null ? 0 : responseBody.length() / 1024);

        if (!statusCode.is2xxSuccessful()) {
            // 上游错误：原样透传给客户端，便于客户端看到 DeepSeek 真实的报错。
            log.warn("upstream non-streaming error status={} body={}", statusCode.value(), preview(responseBody));
            response.setStatus(statusCode.value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.getWriter().write(responseBody == null ? "{}" : responseBody);
            return;
        }

        try {
            ObjectNode parsed = (ObjectNode) mapper.readTree(responseBody);
            // 1) 把响应里的 reasoning_content 写进缓存，下一轮 Cursor 缺它时能查回来。
            recordResponseReasoning(parsed, prepared);
            // 2) 是否把 reasoning 镜像到 content 里给 UI 看（默认开启）。
            if (props.isDisplayReasoning()) {
                CursorReasoningDisplayAdapter.foldReasoningIntoContent(parsed, props.isCollapsibleReasoning());
            }
            // 3) 把 model 字段换回客户端的原始 model（fallback 行为对客户端透明）。
            if (parsed.has("model")) {
                parsed.put("model", prepared.originalModel());
            }
            String rewritten = mapper.writeValueAsString(parsed);
            response.setStatus(statusCode.value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.getWriter().write(rewritten);
        } catch (Exception e) {
            // 解析/改写失败时退化为原样透传，至少不让客户端拿不到响应。
            log.warn("failed to rewrite non-streaming response: {}", e.getMessage());
            response.setStatus(statusCode.value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.getWriter().write(responseBody == null ? "{}" : responseBody);
        }
    }

    /**
     * 把非流式响应里所有 choice 的 message.reasoning_content 写入缓存。
     * 用 {@link PreparedRequest#recordResponseScope()} 和 {@link PreparedRequest#recordResponseMessages()}
     * 作为「下一轮请求会用什么 scope 来查」的视角，确保 key 能对上。
     */
    private void recordResponseReasoning(ObjectNode response, PreparedRequest prepared) {
        JsonNode choices = response.path("choices");
        if (!choices.isArray()) return;
        String scope = prepared.recordResponseScope();
        List<JsonNode> priorMessages = prepared.recordResponseMessages();
        for (JsonNode rawChoice : choices) {
            JsonNode messageNode = rawChoice.path("message");
            if (messageNode == null || !messageNode.isObject()) continue;
            store.storeAssistantMessage(messageNode, scope, prepared.cacheNamespace(), priorMessages);
        }
    }

    /* ---------------- 流式 ---------------- */

    /**
     * 流式请求处理：边收上游 SSE 边给客户端转发，同时累加 reasoning 等流结束后写缓存。
     *
     * <p>整体流程：
     * <ol>
     *   <li>用 {@code exchangeToFlux} 在同一个 Reactor 链里发请求 + 拿响应头 + 拿 body 流</li>
     *   <li>非 2xx 状态：把上游 body 当成 JSON 错误转给客户端，结束</li>
     *   <li>2xx 状态：先发响应头给客户端（text/event-stream），再开始流转发</li>
     *   <li>每个 chunk：拼到行缓冲 → 切 SSE 事件 → 单独解析每个 event：
     *       <ul>
     *         <li>注释行原样透传</li>
     *         <li>{@code data: [DONE]}：把 reasoning 落库 + 闭合 thinking 块 + 转发 [DONE]</li>
     *         <li>JSON chunk：{@code accumulator.ingestChunk} → {@code adapter.rewriteChunk}
     *             （把 reasoning 镜像到 content）→ 把 model 字段还原 → 转发</li>
     *       </ul>
     *   </li>
     *   <li>流自然结束（doOnComplete）：处理掉残留行缓冲；如果上游没发 [DONE]，
     *       自己合成一个发给客户端，避免 Cursor UI 卡住</li>
     *   <li>流出错：把已经累积的 reasoning 落库，避免重连后丢失</li>
     * </ol>
     */
    private void handleStreaming(PreparedRequest prepared,
                                 String authorization,
                                 HttpServletResponse response) throws IOException {
        String body;
        try {
            body = mapper.writeValueAsString(prepared.payload());
        } catch (Exception e) {
            sendJsonError(response, 500, "Failed to serialize upstream request: " + e.getMessage());
            return;
        }

        long t0 = System.currentTimeMillis();
        log.info("├ upstream → POST {}/chat/completions  body_size={}KB", props.getBaseUrl(), body.length() / 1024);

        OutputStream out = response.getOutputStream();
        StreamAccumulator accumulator = new StreamAccumulator(mapper);
        // displayReasoning 关闭时不创建 adapter，省掉每个 chunk 的镜像开销。
        CursorReasoningDisplayAdapter adapter = props.isDisplayReasoning()
                ? new CursorReasoningDisplayAdapter(mapper, props.isCollapsibleReasoning())
                : null;
        String scope = prepared.recordResponseScope();
        List<JsonNode> priorMessages = prepared.recordResponseMessages();
        StringBuilder lineBuf = new StringBuilder();
        // 用单元素数组做「effectively final 的可变状态」，因为下面要在 lambda 里写。
        boolean[] sawDone = {false};
        long[] firstChunkAt = {0L};
        long[] chunkCount = {0L};
        boolean[] headersSent = {false};

        try {
            // 关键：流式的 body 也必须在 exchangeToFlux 的 lambda 里消费。
            // 否则 Reactor 会在 lambda 返回前释放 body 流，外面 bodyToFlux 拿到的是空 Flux，
            // 0 chunk 就 doOnComplete，Cursor 收到完全空的响应会无限重试。这是踩过的坑。
            webClient.post()
                    .uri("/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, authorization)
                    .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                    .header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE)
                    // identity 关掉 gzip：SSE 里如果上游意外开了压缩会变成乱码二进制。
                    .header(HttpHeaders.ACCEPT_ENCODING, "identity")
                    .bodyValue(body)
                    .exchangeToFlux(cr -> {
                        HttpStatusCode statusCode = cr.statusCode();
                        long ttfb = System.currentTimeMillis() - t0;
                        log.info("├ upstream ← status={}  ttfb={}ms", statusCode.value(), ttfb);
                        if (!statusCode.is2xxSuccessful()) {
                            // 上游错误：把 body 当成 JSON 错误一次性透传，然后结束 Flux。
                            return cr.bodyToMono(String.class)
                                    .defaultIfEmpty("")
                                    .doOnNext(errBody -> writeUpstreamError(statusCode, errBody, response, out, headersSent))
                                    .thenMany(reactor.core.publisher.Flux.empty());
                        }
                        // 2xx：先把响应头发给客户端，再把 body 流交给下游 doOnNext 处理。
                        prepareStreamingHeaders(response, statusCode, headersSent);
                        return cr.bodyToFlux(DataBuffer.class);
                    })
                    .doOnNext(buf -> {
                        // DataBuffer 必须 release，否则会泄漏 Netty 直接内存。
                        byte[] bytes = new byte[buf.readableByteCount()];
                        buf.read(bytes);
                        DataBufferUtils.release(buf);
                        String chunk = new String(bytes, StandardCharsets.UTF_8);
                        if (firstChunkAt[0] == 0L) {
                            firstChunkAt[0] = System.currentTimeMillis();
                            log.info("├ first chunk after {}ms ({}B)", firstChunkAt[0] - t0, bytes.length);
                        }
                        chunkCount[0]++;
                        processStreamingChunk(chunk, lineBuf, accumulator, adapter, scope,
                                prepared.cacheNamespace(), priorMessages, prepared.originalModel(), sawDone, out);
                    })
                    .doOnComplete(() -> {
                        // 只有真的收到过 chunk 才需要做收尾——错误路径下这里不该再写任何东西
                        // （chunkCount=0 通常意味着已经被 writeUpstreamError 处理过了）。
                        if (chunkCount[0] > 0) {
                            finalizeStream(lineBuf, accumulator, adapter, scope, prepared.cacheNamespace(),
                                    priorMessages, prepared.originalModel(), sawDone, out);
                        }
                        log.info("└ stream completed chunks={} total={}ms", chunkCount[0], System.currentTimeMillis() - t0);
                    })
                    .doOnError(err -> {
                        log.error("└ upstream stream error after {}ms chunks={}: {}",
                                System.currentTimeMillis() - t0, chunkCount[0], err.toString());
                        // 出错也要把已经收到的 reasoning 落库，免得下一轮再 miss 一遍。
                        accumulator.storeReasoning(store, scope, prepared.cacheNamespace(), priorMessages);
                    })
                    .blockLast();
        } catch (Exception e) {
            log.error("└ streaming pipeline failed: {}", e.toString());
            accumulator.storeReasoning(store, scope, prepared.cacheNamespace(), priorMessages);
        }
        try {
            out.flush();
        } catch (IOException ignore) {
            // 客户端可能已经断开，忽略即可。
        }
    }

    /** 在第一次成功响应时设置流式响应头。多次调用幂等，由 headersSent 兜底。 */
    private void prepareStreamingHeaders(HttpServletResponse response, HttpStatusCode statusCode, boolean[] headersSent) {
        if (headersSent[0]) return;
        response.setStatus(statusCode.value());
        response.setContentType(MediaType.TEXT_EVENT_STREAM_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("Connection", "keep-alive");
        // X-Accel-Buffering: no 让 nginx 这类反代不要缓冲 SSE，否则客户端要等大块数据才看到 chunk。
        response.setHeader("X-Accel-Buffering", "no");
        headersSent[0] = true;
    }

    /** 上游在流式入口返回非 2xx 时，把 body 当 JSON 错误转给客户端。 */
    private void writeUpstreamError(HttpStatusCode statusCode, String errBody, HttpServletResponse response,
                                    OutputStream out, boolean[] headersSent) {
        if (headersSent[0]) return;
        log.warn("├ upstream streaming error status={} body={}", statusCode.value(), preview(errBody));
        response.setStatus(statusCode.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        headersSent[0] = true;
        try {
            out.write((errBody == null ? "{}" : errBody).getBytes(StandardCharsets.UTF_8));
            out.flush();
        } catch (IOException ignore) {
            // 客户端已断开，没什么好做的。
        }
    }

    /** 非流式上游响应的简易封装：把 status + body 一起塞进 Mono 链里，避免 ClientResponse 跨 lambda 引用。 */
    private record UpstreamResult(HttpStatusCode status, String body) {}

    /**
     * 处理 Netty 给到的一段字节缓冲：拼接到 lineBuf，按 SSE 事件边界（连续两个换行）切分；
     * 中间完整的事件交给 {@link #handleSseEvent}，最后那段不完整的留在 lineBuf 等下一波数据。
     */
    private void processStreamingChunk(String chunk,
                                       StringBuilder lineBuf,
                                       StreamAccumulator accumulator,
                                       CursorReasoningDisplayAdapter adapter,
                                       String scope,
                                       String cacheNamespace,
                                       List<JsonNode> priorMessages,
                                       String originalModel,
                                       boolean[] sawDone,
                                       OutputStream out) {
        if (chunk == null) return;
        // SSE 事件以 "\n\n" 分隔；网络层切包不一定恰好落在事件边界，
        // 所以用 lineBuf 缓存最后一个不完整的事件，等下一波数据到了再拼接。
        lineBuf.append(chunk);
        String all = lineBuf.toString();
        // 按空行切，最后一段可能是半截事件，保留到 lineBuf 等下一波数据。
        String[] events = all.split("\n\n", -1);
        lineBuf.setLength(0);
        lineBuf.append(events[events.length - 1]);
        for (int i = 0; i < events.length - 1; i++) {
            handleSseEvent(events[i], accumulator, adapter, scope, cacheNamespace,
                    priorMessages, originalModel, sawDone, out);
        }
    }

    /**
     * 流自然结束时的收尾工作：
     * <ol>
     *   <li>处理 lineBuf 里残留的未闭合事件（罕见，但可能上游不严格按 \n\n 结尾）</li>
     *   <li>如果整段流都没看到 [DONE]：照样把 reasoning 落库 + 闭合 thinking 块 +
     *       自己伪造一个 [DONE] 给客户端，避免 Cursor UI 卡住</li>
     * </ol>
     */
    private void finalizeStream(StringBuilder lineBuf,
                                StreamAccumulator accumulator,
                                CursorReasoningDisplayAdapter adapter,
                                String scope,
                                String cacheNamespace,
                                List<JsonNode> priorMessages,
                                String originalModel,
                                boolean[] sawDone,
                                OutputStream out) {
        String tail = lineBuf.toString();
        if (!tail.isEmpty()) {
            handleSseEvent(tail, accumulator, adapter, scope, cacheNamespace,
                    priorMessages, originalModel, sawDone, out);
        }
        if (!sawDone[0]) {
            // 上游没发 [DONE] 就关流：照样把 reasoning 落库，
            // 再补一个 thinking 闭合 chunk，最后伪造一个 [DONE] 给客户端，避免 Cursor UI 卡住。
            accumulator.storeReasoning(store, scope, cacheNamespace, priorMessages);
            if (adapter != null) {
                ObjectNode closing = adapter.flushChunk(originalModel);
                if (closing != null) {
                    writeSseData(out, closing);
                }
            }
            writeRaw(out, "data: [DONE]\n\n");
        }
    }

    /**
     * 处理一个完整的 SSE event。可能是：
     * <ul>
     *   <li>注释行（{@code :heartbeat} 之类）：原样透传</li>
     *   <li>{@code data: [DONE]}：终止流，把 reasoning 落库后转发 [DONE]</li>
     *   <li>{@code data: {...JSON chunk...}}：累加 + 镜像 reasoning + 重写 model + 转发</li>
     * </ul>
     */
    private void handleSseEvent(String event,
                                StreamAccumulator accumulator,
                                CursorReasoningDisplayAdapter adapter,
                                String scope,
                                String cacheNamespace,
                                List<JsonNode> priorMessages,
                                String originalModel,
                                boolean[] sawDone,
                                OutputStream out) {
        if (event == null) return;
        String trimmed = event.strip();
        if (trimmed.isEmpty()) return;

        // 一个 SSE 事件里可能有多行 "data:"（OpenAI 偶尔会拆），全部拼起来当一个 payload。
        String[] lines = event.split("\\r?\\n");
        StringBuilder dataPayload = new StringBuilder();
        boolean isData = false;
        for (String line : lines) {
            if (line.startsWith("data:")) {
                isData = true;
                if (dataPayload.length() > 0) dataPayload.append('\n');
                // 去掉 "data:" 前缀和它后面紧跟的空格。
                dataPayload.append(line.substring(5).trim());
            }
        }
        if (!isData) {
            // ":heartbeat" 之类的注释行，原样透传给客户端。
            writeRaw(out, event + "\n\n");
            return;
        }
        String payload = dataPayload.toString();
        if ("[DONE]".equals(payload)) {
            // 转发 [DONE] 之前先把 reasoning 落库，免得客户端在收到 [DONE] 之前就断开。
            accumulator.storeReasoning(store, scope, cacheNamespace, priorMessages);
            if (adapter != null) {
                ObjectNode closing = adapter.flushChunk(originalModel);
                if (closing != null) {
                    writeSseData(out, closing);
                }
            }
            writeRaw(out, "data: [DONE]\n\n");
            sawDone[0] = true;
            return;
        }
        try {
            JsonNode parsed = mapper.readTree(payload);
            if (!parsed.isObject()) {
                // 上游发了非 object payload，不知道怎么处理，原样透传。
                writeRaw(out, event + "\n\n");
                return;
            }
            ObjectNode chunk = (ObjectNode) parsed;
            // 1) 累加状态，方便流结束时整体落库。
            accumulator.ingestChunk(chunk);
            // 2) 「准最终态」尝试性写入：tool_call 都拿到 id 之后就先存一份。
            accumulator.storeReadyReasoning(store, scope, cacheNamespace, priorMessages);
            // 3) 把 reasoning 镜像到 content 里给 UI 看（如果开了 displayReasoning）。
            if (adapter != null) {
                adapter.rewriteChunk(chunk);
            }
            // 4) 把 model 字段换回客户端原始 model，避免有些客户端做严格校验。
            if (chunk.has("model")) {
                chunk.put("model", originalModel);
            }
            writeSseData(out, chunk);
        } catch (Exception e) {
            // 解析失败也原样透传，至少不让客户端断流。
            log.warn("failed to parse SSE chunk, passing through: {}", e.getMessage());
            writeRaw(out, event + "\n\n");
        }
    }

    /** 写一个 SSE 数据事件（自动加 "data: " 前缀和 "\n\n" 结尾），失败时静默忽略客户端断开。 */
    private void writeSseData(OutputStream out, ObjectNode chunk) {
        try {
            byte[] bytes = ("data: " + mapper.writeValueAsString(chunk) + "\n\n")
                    .getBytes(StandardCharsets.UTF_8);
            out.write(bytes);
            out.flush();
        } catch (IOException e) {
            // 客户端已断开，没什么好做的。
        }
    }

    /** 写一段已经组装好的原始字节（比如直接转发上游的注释行 / 自己生成的 [DONE]）。 */
    private void writeRaw(OutputStream out, String raw) {
        try {
            out.write(raw.getBytes(StandardCharsets.UTF_8));
            out.flush();
        } catch (IOException e) {
            // 客户端已断开，没什么好做的。
        }
    }

    /* ---------------- 工具方法 ---------------- */

    /**
     * 解析 Authorization header。优先用客户端发来的 Bearer token；
     * 客户端没传时尝试用配置里预置的 key 兜底。
     *
     * @return 完整的 Authorization 头值（"Bearer xxx"）；都没有就返回 null
     */
    private String readAuthorizationHeader(HttpServletRequest request) {
        String header = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (header != null && !header.isBlank() && header.toLowerCase().startsWith("bearer ")) {
            return header.trim();
        }
        if (props.getKey() != null && !props.getKey().isEmpty()) {
            return "Bearer " + props.getKey();
        }
        return null;
    }

    /** 按需附加 CORS 头。{@code cors=false} 时直接 noop，避免给单机 Cursor 用户加无谓的头。 */
    private void applyCorsHeaders(HttpServletResponse response) {
        if (!props.isCors()) return;
        response.setHeader("Access-Control-Allow-Origin", "*");
        response.setHeader("Access-Control-Allow-Methods", "POST, GET, OPTIONS");
        response.setHeader("Access-Control-Allow-Headers", "Origin, Content-Type, Accept, Authorization");
        response.setHeader("Access-Control-Expose-Headers", "Content-Length");
        response.setHeader("Access-Control-Allow-Credentials", "true");
    }

    /** 一致格式的 JSON 错误响应：保持和 OpenAI 兼容（{@code {"error":{"message":"..."}}}）。 */
    private void sendJsonError(HttpServletResponse response, int status, String message) throws IOException {
        ObjectNode err = mapper.createObjectNode();
        err.putObject("error").put("message", message);
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write(mapper.writeValueAsString(err));
    }

    /** 截断超长字符串用作日志预览，避免错误 body 几十 KB 直接打到 stdout。 */
    private static String preview(String s) {
        if (s == null) return "<null>";
        return s.length() > 500 ? s.substring(0, 500) + "..." : s;
    }
}
