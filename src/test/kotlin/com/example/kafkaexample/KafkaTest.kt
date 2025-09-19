package com.example.kafkaexample

import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.TestPropertySource

@SpringBootTest
@EmbeddedKafka(
    partitions = 3,
//    brokerProperties = [
//        "listeners=PLAINTEXT://localhost:9092",
//        "port=9092"
//    ]
    topics = ["test-topic", "test-queue-topic"]
)
@DirtiesContext
@TestPropertySource(
    properties = [
        "spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer",
        "spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer",
        "spring.kafka.consumer.properties.spring.json.trusted.packages=com.example.kafkaexample",
        "spring.kafka.producer.properties.partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
    ]
)
class KafkaTest {

    @Autowired
    private lateinit var myKafkaProducer: MyKafkaProducer

    @Autowired
    private lateinit var queueAdapter: QueueAdapter

    private val logger = LoggerFactory.getLogger(this::class.java)

    @Test
    fun `Produce, Consumer pattern test`() {
        myKafkaProducer.send(TestUser("test", 10))
        Thread.sleep(2000) // 메시지 처리 대기
    }

    @Test
    fun `partition test`() {
        myKafkaProducer.sendQueue(TestUser("0", 10))
        myKafkaProducer.sendQueue(TestUser("1", 10))
        myKafkaProducer.sendQueue(TestUser("2", 10))
        myKafkaProducer.sendQueue(TestUser("3", 10))
        myKafkaProducer.sendQueue(TestUser("4", 10))
        myKafkaProducer.sendQueue(TestUser("5", 10))
        myKafkaProducer.sendQueue(TestUser("6", 10))
        myKafkaProducer.sendQueue(TestUser("7", 10))
        myKafkaProducer.sendQueue(TestUser("8", 10))

        Thread.sleep(10000)
    }

    @Test
    fun `kafka queue test`() {
        myKafkaProducer.sendQueue(TestUser("0", 10))
        myKafkaProducer.sendQueue(TestUser("1", 10))
        myKafkaProducer.sendQueue(TestUser("2", 10))
        myKafkaProducer.sendQueue(TestUser("3", 10))
        myKafkaProducer.sendQueue(TestUser("4", 10))
        myKafkaProducer.sendQueue(TestUser("5", 10))
        myKafkaProducer.sendQueue(TestUser("6", 10))
        myKafkaProducer.sendQueue(TestUser("7", 10))
        myKafkaProducer.sendQueue(TestUser("8", 10))
        myKafkaProducer.sendQueue(TestUser("9", 10))

        Thread.sleep(10000)

        queueAdapter.getAllList("test-queue-topic")?.forEach {
            logger.info("queueAdapter: $it")
        }
    }

}