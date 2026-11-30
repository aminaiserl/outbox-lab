package com.example.outboxlab

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class OutboxLabApplication

fun main(args: Array<String>) {
    runApplication<OutboxLabApplication>(*args)
}
