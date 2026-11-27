package com.techdispatcher.saga;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling // свипер таймаутов резервирования
@SpringBootApplication
public class DispatchSagaApplication {

    public static void main(String[] args) {
        SpringApplication.run(DispatchSagaApplication.class, args);
    }
}
