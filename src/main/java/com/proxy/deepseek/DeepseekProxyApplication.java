package com.proxy.deepseek;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 应用入口。
 *
 * <p>这个 Spring Boot 应用的职责是：在客户端（Cursor 等 OpenAI 兼容工具）
 * 和 DeepSeek API 之间做一层翻译/增强层，专门修补 thinking 模式下
 * {@code reasoning_content} 必须多轮回传、但客户端不会保存这个字段所导致的报错。
 *
 * <p>启动后默认监听 8686 端口（HTTP）。要让外网客户端访问，请用 serveo / ngrok
 * 之类的工具做隧道，详情见项目 README。
 */
@SpringBootApplication
public class DeepseekProxyApplication {
    public static void main(String[] args) {
        SpringApplication.run(DeepseekProxyApplication.class, args);
    }
}
