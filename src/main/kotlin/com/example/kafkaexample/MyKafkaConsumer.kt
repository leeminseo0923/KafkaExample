package com.example.kafkaexample

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component

@Component
class MyKafkaConsumer(
    val queueAdapter: QueueAdapter
) {

    val logger: Logger = LoggerFactory.getLogger(this::class.java)

    @KafkaListener(topics = ["test-topic"], groupId = "my-group")
    fun listen(user: TestUser) = logger.info(
        "Received from queue: $user"
    )

    @KafkaListener(topics = ["test-queue-topic"], groupId = "my-group")
    fun listenQueue1(
        user: TestUser,
        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) receivedTimestamp: Long
    ) {
        logger.info("Received from queue in listenQueue1: $user")
        queueAdapter.enqueue("test-queue-topic", user, receivedTimestamp)
        Thread.sleep(1500)
    }

    @KafkaListener(topics = ["test-queue-topic"], groupId = "my-group")
    fun listenQueue2(
        user: TestUser,
        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) receivedTimestamp: Long
    ) {
        logger.info("Received from queue in listenQueue2: $user")
        queueAdapter.enqueue("test-queue-topic", user, receivedTimestamp)
        Thread.sleep(1000)
    }

    @KafkaListener(topics = ["test-queue-topic"], groupId = "my-group")
    fun listenQueue3(
        user: TestUser,
        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) receivedTimestamp: Long
    ) {
        logger.info("Received from queue in listenQueue3: $user")
//        queueAdapter.enqueue("test-queue-topic", user, receivedTimestamp)
        Thread.sleep(500)
    }
}