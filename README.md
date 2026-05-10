# DeepSeek Cursor Proxy

解决Cursor调用DeepSeek V4 API时，Thinking Mode要求回传`reasoning_content`导致的兼容性问题

## 问题描述

当使用 DeepSeek 的 thinking mode 时，API 要求在多轮对话中将 assistant 消息的 `reasoning_content` 字段回传。但很多客户端（如 Cursor）不会保存和回传这个字段，导致报错：

```
The reasoning_content in the thinking mode must be passed back to the API.
```

## 解决方案

本代理服务拦截客户端和 DeepSeek API 之间的通信：

1. **响应阶段**：从 DeepSeek 的响应中提取 `reasoning_content` 并缓存
2. **请求阶段**：将缓存的 `reasoning_content` 注入到后续请求的 assistant 消息中

## 快速开始

### 前置要求

- Java 17+
- Maven 3.6+

### 构建

```bash
mvn clean package -DskipTests
```

### 运行

```bash
java -jar target/deepseek-cursor-proxy-1.0.0.jar
```

代理默认运行在 **`http://localhost:8686`**（纯 HTTP）。

### 配置

编辑 `src/main/resources/application.yml` 或通过命令行参数覆盖：

```bash
# 修改端口
java -jar target/deepseek-cursor-proxy-1.0.0.jar --server.port=8686

# 设置默认 API Key（也可以由请求 Header 透传）
java -jar target/deepseek-cursor-proxy-1.0.0.jar --deepseek.api.key=sk-your-key

# 修改 DeepSeek API 地址
java -jar target/deepseek-cursor-proxy-1.0.0.jar --deepseek.api.base-url=https://api.deepseek.com

# 切换 thinking 模式或推理强度
java -jar target/deepseek-cursor-proxy-1.0.0.jar --deepseek.api.thinking=enabled --deepseek.api.reasoning-effort=max
```

## 通过隧道暴露给 Cursor（推荐）

Cursor 要求 OpenAI Base URL 必须是 HTTPS，所以本地 HTTP 服务需要用隧道做一层 TLS。
最简单的方案是 [serveo](https://serveo.net)（免账号、免装客户端）：

```bash
ssh -o StrictHostKeyChecking=no \
    -o ServerAliveInterval=60 \
    -o ExitOnForwardFailure=yes \
    -tt -R 80:localhost:8686 serveo.net
```

启动后会打印一条形如 `https://xxxxx-xx-xx-xx-xx.serveousercontent.com` 的公网地址，
把它加 `/v1` 填进 Cursor 的 OpenAI Base URL 即可。

> ⚠️ 不要把本地 8686 改成 HTTPS：serveo / ngrok 等隧道默认以 HTTP 明文回灌
> 本地端口，HTTPS Connector 会回 `Bad Request: This combination of host and port requires TLS.`。
> 外层 TLS 已经由隧道提供商的证书负责，本地保持 HTTP 即可。

## 在 Cursor 中使用

1. 启动代理服务（`java -jar target/deepseek-cursor-proxy-1.0.0.jar`）。
2. 启动隧道，拿到公网 HTTPS 地址。
3. 在 Cursor 设置中，把 DeepSeek 的 API Base URL 配置为：

   ```
   https://<你的隧道地址>/v1
   ```

4. API Key 沿用你的 DeepSeek key，无需修改。

## 工作原理

```
Cursor  -->  隧道 (HTTPS)  -->  Proxy (localhost:8686)  -->  DeepSeek API
                                       |
                                       ├─ 字段白名单过滤（去除 Cursor 私有字段）
                                       ├─ 强制 thinking + reasoning_effort
                                       ├─ 注入缓存的 reasoning_content
                                       ├─ 流式聚合 + 多 key 索引落盘
                                       └─ 镜像 reasoning_content 到 <details> 块
```

1. Cursor 发出 OpenAI 风格请求 → 隧道 → 代理。
2. `RequestTransformer` 把请求按 DeepSeek thinking-mode 严格契约重写。
3. `ReasoningStore` 用消息签名 / tool_call_id / tool_call 签名 / 工具名等多种 key
   把 reasoning_content 落库，下一轮自动命中。
4. 流式响应一边转发给 Cursor，一边由 `StreamAccumulator` 累加；
   `CursorReasoningDisplayAdapter` 把 `reasoning_content` 折叠进 `<details>` 块，让 Cursor UI 直接展示思考过程。

## 支持特性

- 非流式 / 流式（SSE）请求代理
- DeepSeek thinking mode 全套契约（`thinking`、`reasoning_effort`、`reasoning_content` 注入）
- 多轮对话 reasoning_content 自动缓存与命中（多 key 索引）
- 把 reasoning 实时镜像进 Cursor 可见的 `<details><summary>Thinking</summary>` 块
- 透传 Authorization Header / 兼容 `max_completion_tokens` / `functions` 等老字段
- 同时支持 `/chat/completions` 和 `/v1/chat/completions`、`/healthz`、`/v1/models`
