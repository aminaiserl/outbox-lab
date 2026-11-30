package com.example.outboxlab

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication

@SpringBootApplication
@ConfigurationPropertiesScan
class OutboxLabApplication

fun main(args: Array<String>) {
    runApplication<OutboxLabApplication>(*args)
}
