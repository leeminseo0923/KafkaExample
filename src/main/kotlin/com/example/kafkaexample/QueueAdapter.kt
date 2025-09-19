package com.example.kafkaexample

import org.springframework.data.redis.core.RedisTemplate
import org.springframework.stereotype.Component

@Component
class QueueAdapter(
    val redisTemplate: RedisTemplate<String, String>
) {

    fun enqueue(queueName: String, user: TestUser, enteredAt: Long) {
        redisTemplate.opsForZSet().add(queueName, user.name, user.age.toDouble())
    }

    fun getAllList(queueName: String): Set<String?>? {
        return redisTemplate.opsForZSet().range(queueName, 0, -1)
    }
}