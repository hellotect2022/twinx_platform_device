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
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration
import java.time.OffsetDateTime
import java.util.*

class SeismoWtvb02Processor(
    private val client: ReactiveModbusClient,
    private val kafkaProducerService: KafkaProducerService,
    private val pollIntervalMs: Long = 1000L,
    private val deviceList: List<HashMap<String, Any>>
) : DeviceMainProcessInitializer.Processor {

    private val log = LoggerFactory.getLogger(SeismoWtvb02Processor::class.java)
    // 코루틴 스코프 생성
    private val processorScope = CoroutineScope(Dispatchers.IO+ SupervisorJob())
    private var pollingJob: Job? = null
    private var lastRunTime: OffsetDateTime? = null

    enum class REG_ADDR_TB(val code:Int) {
        REG_AX(0x34),REG_AY(0x35),REG_AZ(0x36),
        REG_GX(0x37),REG_GY(0x38),REG_GZ(0x39),
        REG_VX(0x3A),REG_VY(0x3B),REG_VZ(0x3C),
        REG_ADX(0x3D),REG_ADY(0x3E),REG_ADZ(0x3F),
        REG_TMP(0x40),
        REG_DX(0x41),REG_DY(0x42),REG_DZ(0x43),
        REG_HZX(0x44),REG_HZY(0x45),REG_HZZ(0x46)
    }


    override fun startProcessing(): Job? {
        pollingJob = processorScope.launch {
            // 첫 실행 시점을 목표 주기 시간의 정각에 맞추기 위한 초기 지연 시간 계산 (옵션)
            // 1. 초기 지연 시간 계산
            val initialDelayMs = pollIntervalMs - (System.currentTimeMillis() % pollIntervalMs)
            delay(initialDelayMs)

            // 2. 무한 루프로 주기적 실행 (Flux.interval 대체)
            while (isActive) { // processorScope가 취소되면 중단됨
                val startTime = System.currentTimeMillis()
                // 1. 🌟 현재 시간을 기록하고 이전 시간과의 차이를 계산합니다.
                val currentTime = checkTimeInterval()

                val response = deviceList.map {device->
                    async {
                        val metaData = device["meta_data"] as HashMap<String?, Any?>
                        val modbusSlaveId = metaData["modbusSlaveId"] as Int
                        val deviceId = device["id"] as Int

                        try {
                            // client의 메서드가 Mono를 반환한다면 .awaitSingle() 호출
                            val response = client.readHoldingRegisters(address = 0x34, quantity = 19, slaveId = modbusSlaveId)
                            Triple(deviceId, response, currentTime)
                        } catch (e: Exception) {
                            log.error("장치 $modbusSlaveId 읽기 실패: ${e.message}")
                            Triple(deviceId, ModbusResponse(slaveId = modbusSlaveId, isError = true), currentTime)
                        }
                    }
                }.awaitAll()

                response.forEach { (deviceId, response, time)->
                    if (response.data == null || response.isError) {
                        log.warn("장치 $deviceId 의 응답 데이터가 비어있습니다.")
                        return@forEach
                    }

                    val data = response.data!!
                    val ax = data[calIndex(REG_ADDR_TB.REG_AX.code)].toShort().toDouble() / 32768.0 * 16.0
                    val ay = data[calIndex(REG_ADDR_TB.REG_AY.code)].toShort().toDouble() / 32768.0 * 16.0
                    val az = data[calIndex(REG_ADDR_TB.REG_AZ.code)].toShort().toDouble() / 32768.0 * 16.0
                    val vx = data[calIndex(REG_ADDR_TB.REG_VX.code)].toShort().toDouble()
                    val vy = data[calIndex(REG_ADDR_TB.REG_VY.code)].toShort().toDouble()
                    val vz = data[calIndex(REG_ADDR_TB.REG_VZ.code)].toShort().toDouble()
                    val temp = data[calIndex(REG_ADDR_TB.REG_TMP.code)].toShort().toDouble() / 100.0
                    val sx = data[calIndex(REG_ADDR_TB.REG_DX.code)].toShort().toDouble()
                    val sy = data[calIndex(REG_ADDR_TB.REG_DY.code)].toShort().toDouble()
                    val sz = data[calIndex(REG_ADDR_TB.REG_DZ.code)].toShort().toDouble()
                    val fx = data[calIndex(REG_ADDR_TB.REG_HZX.code)].toShort().toDouble()
                    val fy = data[calIndex(REG_ADDR_TB.REG_HZY.code)].toShort().toDouble()
                    val fz = data[calIndex(REG_ADDR_TB.REG_HZZ.code)].toShort().toDouble()

                    val root: ObjectNode = JsonHelper.getIstance().createObjectNode()
                    root.put("id", UUID.randomUUID().toString())
                    root.put("device_id", deviceId) // TODO: 실제 deviceId 주입
                    root.put("type", "seismo")

                    val value: ObjectNode = JsonHelper.getIstance().createObjectNode()
                    value.put("vx", vx).put("vy", vy).put("vz", vz)
                        .put("ax", ax).put("ay", ay).put("az", az)
                        .put("temp", temp)
                        .put("sx", sx).put("sy", sy).put("sz", sz)
                        .put("fx", fx).put("fy", fy).put("fz", fz)

                    root.set<JsonNode?>("value", value)
                    root.put("ins_time", time.toString())
                    val result = JsonHelper.toJson(root)
                    log.debug("데이터: {}", result.substring(0,20))
                    kafkaProducerService.publishMessage("sensor","seismo",result)
                }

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
//                        client.readHoldingRegisters(address=0x34, quantity = 19, slaveId = modbusSlaveId)
//                            .map { response-> Triple(deviceId,response,currentTime) }
//                    }
//
//                    Flux.merge(requests) // 모든 요청을 병렬 실행
//                        .collectList() // 4개의 응답이 모두 도착할 때까지 기다려 하나의 List<Pair<...>>로 묶습니다.
//                        .onErrorResume { error ->
//                            println("Error in concurrent reading: ${error.message}")
//                            Mono.just(emptyList()) // 오류 발생 시 빈 리스트 반환
//                        }
//                }
//                .asFlow()
//                .collect { responseList->
//                    responseList.forEach { (deviceId, response, time)->
//                        //println("deviceId : $deviceId, response: $response")
//                        val data = response.data!!
//                        val ax = data[calIndex(REG_ADDR_TB.REG_AX.code)].toShort().toDouble() / 32768.0 * 16.0
//                        val ay = data[calIndex(REG_ADDR_TB.REG_AY.code)].toShort().toDouble() / 32768.0 * 16.0
//                        val az = data[calIndex(REG_ADDR_TB.REG_AZ.code)].toShort().toDouble() / 32768.0 * 16.0
//                        val vx = data[calIndex(REG_ADDR_TB.REG_VX.code)].toShort().toDouble()
//                        val vy = data[calIndex(REG_ADDR_TB.REG_VY.code)].toShort().toDouble()
//                        val vz = data[calIndex(REG_ADDR_TB.REG_VZ.code)].toShort().toDouble()
//                        val temp = data[calIndex(REG_ADDR_TB.REG_TMP.code)].toShort().toDouble() / 100.0
//                        val sx = data[calIndex(REG_ADDR_TB.REG_DX.code)].toShort().toDouble()
//                        val sy = data[calIndex(REG_ADDR_TB.REG_DY.code)].toShort().toDouble()
//                        val sz = data[calIndex(REG_ADDR_TB.REG_DZ.code)].toShort().toDouble()
//                        val fx = data[calIndex(REG_ADDR_TB.REG_HZX.code)].toShort().toDouble()
//                        val fy = data[calIndex(REG_ADDR_TB.REG_HZY.code)].toShort().toDouble()
//                        val fz = data[calIndex(REG_ADDR_TB.REG_HZZ.code)].toShort().toDouble()
//
//                        val root: ObjectNode = JsonHelper.getIstance().createObjectNode()
//                        root.put("id", UUID.randomUUID().toString())
//                        root.put("device_id", deviceId) // TODO: 실제 deviceId 주입
//                        root.put("type", "seismo")
//
//                        val value: ObjectNode = JsonHelper.getIstance().createObjectNode()
//                        value.put("vx", vx).put("vy", vy).put("vz", vz)
//                            .put("ax", ax).put("ay", ay).put("az", az)
//                            .put("temp", temp)
//                            .put("sx", sx).put("sy", sy).put("sz", sz)
//                            .put("fx", fx).put("fy", fy).put("fz", fz)
//
//                        root.set<JsonNode?>("value", value)
//                        root.put("ins_time", time.toString())
//                        val result = JsonHelper.toJson(root)
//                        log.debug("데이터: {}", result.substring(0,20))
//                        kafkaProducerService.publishMessage("sensor","seismo",result)
//
//
//                    }
//
//                }
//        }
//
//        return pollingJob
//    }

    fun calIndex(regAddr:Int) : Int = regAddr - REG_ADDR_TB.REG_AX.code

    fun checkTimeInterval() : OffsetDateTime {
        val currentTime = OffsetDateTime.now()
        lastRunTime?.let { previousTime ->
            log.debug("[SeismoProcessor] 폴링 간격: {} ms", Duration.between(previousTime, currentTime).toMillis() )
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