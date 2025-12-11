package com.mpole.twinx_device.service

import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.core.entriesAsFlow
import org.springframework.stereotype.Service

@Service
class RedisService(
    private val redisTemplate: ReactiveRedisTemplate<String, Any>
) {
    private val valueOps = redisTemplate.opsForValue()
    private val hashOps = redisTemplate.opsForHash<String,Any>()

    suspend fun set(key:String, value: Any) {
        valueOps.set(key,value).awaitSingle()
    }

    suspend fun get(key:String) : Any? {
        return valueOps.get(key).awaitFirstOrNull()
    }

    suspend fun hset(key:String, hashKey:String, value:Any) {
        hashOps.put(key, hashKey, value).awaitSingle()
    }

    suspend fun hgetall(key:String): List<Map.Entry<*, *>> {
        return hashOps.entriesAsFlow(key).toList()
    }
}