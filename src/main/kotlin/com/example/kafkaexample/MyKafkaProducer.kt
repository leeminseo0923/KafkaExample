package com.example.kafkaexample

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

@Component
class MyKafkaProducer(
    val kafkaTemplate: KafkaTemplate<String, TestUser>,
) {
    val logger: Logger = LoggerFactory.getLogger(this::class.java)
    fun send(user: TestUser) {
        kafkaTemplate.send("test-topic", user)
        logger.info("Sent: $user")
    }

    fun sendQueue(user: TestUser) {
        val n = user.name.last().digitToInt()
        kafkaTemplate.send(
            "test-queue-topic",
            n % 3,
            System.currentTimeMillis(),
            user.name,
            user
        )
        logger.info("sendQueue: Sent: $user")
    }
}