package com.techdispatcher.mcp.config;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.ai.tool.method.MethodToolCallbackProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;

/**
 * Регистрация инструментов MCP и двух JdbcTemplate (fleet / dispatch БД).
 * Каждая БД = свой DataSource: паттерн database per service соблюдается и здесь.
 */
@Configuration
public class McpConfig {

    @Bean
    public MethodToolCallbackProvider toolCallbackProvider(com.techdispatcher.mcp.tools.DispatchTools tools) {
        return MethodToolCallbackProvider.builder().toolObjects(tools).build();
    }

    @Bean
    public DataSource fleetDataSource(@Value("${fleet.db.url}") String url,
                                      @Value("${fleet.db.user}") String user,
                                      @Value("${fleet.db.password}") String password) {
        return dataSource(url, user, password);
    }

    @Bean
    public DataSource dispatchDataSource(@Value("${dispatch.db.url}") String url,
                                         @Value("${dispatch.db.user}") String user,
                                         @Value("${dispatch.db.password}") String password) {
        return dataSource(url, user, password);
    }

    @Bean
    public JdbcTemplate fleetJdbc(@Qualifier("fleetDataSource") DataSource ds) {
        return new JdbcTemplate(ds);
    }

    @Bean
    public JdbcTemplate dispatchJdbc(@Qualifier("dispatchDataSource") DataSource ds) {
        return new JdbcTemplate(ds);
    }

    @Bean
    public DataSourceTransactionManager fleetTx(@Qualifier("fleetDataSource") DataSource ds) {
        return new DataSourceTransactionManager(ds);
    }

    private static HikariDataSource dataSource(String url, String user, String password) {
        var ds = new HikariDataSource();
        ds.setJdbcUrl(url);
        ds.setUsername(user);
        ds.setPassword(password);
        ds.setMaximumPoolSize(2);
        ds.setPoolName("mcp-" + url.substring(url.lastIndexOf('/') + 1));
        return ds;
    }
}
