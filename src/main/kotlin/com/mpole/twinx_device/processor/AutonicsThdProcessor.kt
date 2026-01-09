package com.mpole.twinx_device.processor

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.mpole.twinx_device.DeviceMainProcessInitializer
import com.mpole.twinx_device.transport.modbus.client.ReactiveModbusClient
import com.mpole.twinx_device.service.KafkaProducerService
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse
import com.mpole.twinx_library.utils.JsonHelper
import kotlinx.coroutines.*
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.reactor.awaitSingle
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import java.time.Duration
import java.time.OffsetDateTime
import java.util.*


// THD : Thermal Humidity (온습도)
class AutonicsThdProcessor(
    private val client: ReactiveModbusClient,
    private val kafkaProducerService: KafkaProducerService,
    private val pollIntervalMs: Long = 1000L,
    private val deviceList: List<HashMap<String, Any>>

) : DeviceMainProcessInitializer.Processor {
    private val log = LoggerFactory.getLogger(AutonicsThdProcessor::class.java)
    // 코루틴 스코프 생성
    private val processorScope = CoroutineScope(Dispatchers.IO+ SupervisorJob())
    private var pollingJob: Job? = null
    private var lastRunTime: OffsetDateTime? = null

    override fun startProcessing(): Job? {
        pollingJob = processorScope.launch {
            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
            delay(initialDelayMs)
            // Flux.interval 대신 코루틴의 while 루프와 delay를 사용하여 안전하게 처리
            while (isActive) {
                val startTime = System.currentTimeMillis()
                val currentTime = checkTimeInterval()

                try {
                    for (device in deviceList) {
                        val metaData = device["meta_data"] as? HashMap<*, *>
                        val modbusSlaveId = metaData?.get("modbusSlaveId") as? Int ?: 1 // ID 확인 필수
                        val deviceId = device["id"] as Int

                        try {
                            // awaitSingle()을 사용하여 응답이 올 때까지 대기 (순차 처리)
                            val response = client.readInputRegisters(slaveId = modbusSlaveId, quantity = 2, address = 0)
                                //.awaitSingle()

                            if (!response.isError && response.data != null) {
                                processData(deviceId, response, currentTime)
                            } else {
                                log.error("장치 {} 응답 에러: {}", deviceId, response)
                            }
                        } catch (e: Exception) {
                            log.error("장치 {} 통신 중 예외 발생: {}", deviceId, e.message)
                        }
                    }
                }catch (e: Exception) {
                    log.error("${this::class.simpleName} 폴링루프 중 치명적인 오류",e)
                }

                // 남은 시간만큼 대기하여 정확한 주기를 유지
                val elapsedTime = System.currentTimeMillis() - startTime
                val nextDelay = (pollIntervalMs - elapsedTime).coerceAtLeast(0L)
                if (elapsedTime > pollIntervalMs) {
                    log.warn("폴링 시간이 주기보다 깁니다! 소요시간: ${elapsedTime}ms")
                }
                delay(nextDelay)
            }
        }
        return pollingJob
    }

//    override fun startProcessing(): Job? {
//        pollingJob = processorScope.launch {
//            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
//            val initialDelayMs: Long = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
//
//            Flux
//                .interval(Duration.ofMillis(initialDelayMs),Duration.ofMillis(pollIntervalMs)) // 지연시간, delay
//                .flatMap {
//                    // 1. 🌟 현재 시간을 기록하고 이전 시간과의 차이를 계산합니다.
//                    val currentTime = checkTimeInterval()
//
//                    val requests = deviceList.map { device->
//                        val modbusSlaveId = (device.get("meta_data") as HashMap<String?, Any?>).get("modbusSlaveId") as Int
//                        val deviceId = device.get("id") as Int
//
//                        // ALL Measurement table
//                       client.readInputRegisters(slaveId = modbusSlaveId, quantity = 2, address = 0)
//                           .map { response-> Triple(deviceId,response,currentTime) }
//
//                    }
//
//                    Flux.concat(requests) // 모든 요청을 순차 실행
//                    //Flux.merge(requests) // 모든 요청을 병렬 실행
//                        //.collectList() // 12개의 장치 모두를 수집 하지 않고 그때그때 마다 보낸다.
//                        .onErrorResume { error ->
//                            println("Error in concurrent reading: ${error.message}")
//                            //Mono.just(emptyList()) // 오류 발생 시 빈 리스트 반환
//                            Flux.empty()
//                        }
//                }
//                .asFlow()
//                .collect { (deviceId, responseList, time) -> // (responseList로 이름을 변경했습니다)
//                    try {
//                        processData(deviceId,responseList,time)
//                    }catch (e: Exception) {
//                        log.error("${this::class.simpleName} 처리 중 오류",e)
//                    }
//
//                }
//        }
//
//        return pollingJob
//    }

    private suspend fun processData(deviceId:Int, responseList: ModbusResponse, time: OffsetDateTime) {
        //println("--- 장치 $deviceId 처리 시작 ---")
        //println(time)
        //println(responseList)
        if (!responseList.isError){
            val registers = responseList.data!!
            val temp = registers[0] / 100f
            val humidity = registers[1] / 100f

            val root: ObjectNode = JsonHelper.getIstance().createObjectNode()
            root.put("id", UUID.randomUUID().toString())
            root.put("device_id", deviceId) // TODO: 실제 deviceId 주입
            root.put("type", "thd")

            val value: ObjectNode = JsonHelper.getIstance().createObjectNode()
            value.put("temp", temp)
                .put("humidity", humidity)

            root.set<JsonNode?>("value", value)
            root.put("ins_time", time.toString())

            val result = JsonHelper.toJson(root)
            //log.info("데이터: {}", result)
            kafkaProducerService.publishMessage("sensor","thd",result)
        }else {
            log.error("에러발생 : {}", responseList)
            //throw Exception("ModbusResponse 에러 발생 : $responseList")
        }
    }


    fun checkTimeInterval() : OffsetDateTime {
        val currentTime = OffsetDateTime.now()
        lastRunTime?.let { previousTime ->
            log.debug("${this::class.simpleName} 폴링 간격: {} ms", Duration.between(previousTime, currentTime).toMillis() )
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