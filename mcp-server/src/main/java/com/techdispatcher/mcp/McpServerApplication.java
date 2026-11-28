package com.techdispatcher.mcp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * MCP-сервер tech-dispatcher (stdio-транспорт).
 * Запускается AI-клиентом (ZCode и т.п.) как дочерний процесс: stdout — только JSON-RPC,
 * логи уходят в файл (см. application.yml), иначе протокол ломается.
 */
@SpringBootApplication
public class McpServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(McpServerApplication.class, args);
    }
}
