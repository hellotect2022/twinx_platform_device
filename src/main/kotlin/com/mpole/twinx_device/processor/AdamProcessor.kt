package com.mpole.twinx_device.processor

import com.mpole.twinx_device.DeviceMainProcessInitializer
import com.mpole.twinx_device.service.KafkaProducerService
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse
import com.mpole.twinx_device.transport.modbus.client.ReactiveModbusClient
import kotlinx.coroutines.*
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactive.awaitSingle
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Duration
import java.time.OffsetDateTime
import java.util.*

class AdamProcessor(
    private val client: ReactiveModbusClient,
    private val kafkaProducerService: KafkaProducerService,
    private val pollIntervalMs: Long = 1000L,
    private val deviceList: List<HashMap<String, Any>>
) : DeviceMainProcessInitializer.Processor {

    private val log = LoggerFactory.getLogger(AdamProcessor::class.java)
    // 코루틴 스코프 생성
    private val processorScope = CoroutineScope(Dispatchers.IO+ SupervisorJob())
    private var pollingJob: Job? = null
    private var lastRunTime: OffsetDateTime? = null

    override fun startProcessing(): Job? {
        pollingJob = processorScope.launch {
            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
            Flux
                .interval(Duration.ofMillis(initialDelayMs), Duration.ofMillis(pollIntervalMs))
                .flatMap {
                    val currentTime = checkTimeInterval()
                    client.readInputStatus(address=0, quantity = 12)
                }
                .asFlow()
                .collect {response : ModbusResponse->
                    val data = response.data?.get(0)?.toInt() ?: 0
                    // 상위 비트 하이비트 순서를 교체함
                    val highByte = (data shr 8) and 0xFF
                    val lowByte = (data and 0xFF) shl 8

                    for (i in 0 until 12) {
                        // 1을 i만큼 왼쪽으로 시프트하여 마스크 생성 (예: 1, 2, 4, 8, ...)
                        val mask = 1 shl i

                        // data와 mask를 AND 연산하여 해당 비트만 추출
                        if (((lowByte or highByte) and mask) != 0) {
                            // i 번째 비트가 켜져 있음 (1)
                            processorScope.launch {
                                val doAddress = i +10 // 예시 매핑
                                log.info("DI $i 가 켜짐. DO $doAddress 독립적으로 처리 시작.")

                                // 여기서 awaitSingle()은 이 launch {} 코루틴만 일시 중단시킵니다.
                                client.writeSingleCoil(doAddress,true).awaitSingle()
                                log.info("DO $doAddress 켜짐")
                                delay(5000)
                                client.writeSingleCoil(doAddress,false).awaitSingle()
                                log.info("DO $doAddress 꺼짐")

                            }
                        }
                    }
                }

        }

        return pollingJob
    }


    fun checkTimeInterval() : OffsetDateTime {
        val currentTime = OffsetDateTime.now()
        lastRunTime?.let { previousTime ->
            //log.info("${this::class.simpleName} 폴링 간격: {} ms", Duration.between(previousTime, currentTime).toMillis() )
        }
        // 2. 🌟 lastRunTime을 현재 시간으로 업데이트합니다.
        lastRunTime = currentTime
        return currentTime
    }


    override fun stopProcessing() {
        try {
            pollingJob?.cancel()
            processorScope.cancel()
        }finally {
            try {
                client.disconnect()
            }catch (e: Exception) {
                log.error("reactiveModbus client 해제시 오류",e)
            }
        }
    }

    override fun getClient(): ReactiveModbusClient? {
        return this.client
    }

}