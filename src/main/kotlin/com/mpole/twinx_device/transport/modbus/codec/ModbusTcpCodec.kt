package com.mpole.twinx_device.transport.modbus.codec

import com.mpole.twinx_device.transport.modbus.type.ModbusFunction
import com.mpole.twinx_device.transport.modbus.client.ModbusRequest
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse

class ModbusTcpCodec : ModbusFrameCodec {
    override fun encode(request: ModbusRequest, transactionId: Int): ByteArray {
        val pdu = buildPDU(request)
        val mbap = ByteArray(7)

        // MBAP Header
        mbap[0] = (transactionId shr 8).toByte()    // Transaction ID High
        mbap[1] = transactionId.toByte()             // Transaction ID Low
        mbap[2] = 0x00                               // Protocol ID High
        mbap[3] = 0x00                               // Protocol ID Low
        mbap[4] = ((pdu.size + 1) shr 8).toByte()   // Length High
        mbap[5] = (pdu.size + 1).toByte()            // Length Low
        mbap[6] = request.slaveId.toByte()           // Unit ID

        return mbap + pdu
    }

    override fun decode(response: ByteArray): ModbusResponse {
        if (response.size < 9) {
            throw IllegalArgumentException("Invalid Modbus TCP response length")
        }

        val slaveId = response[6].toInt() and 0xFF
        val functionCode = response[7].toInt() and 0xFF

        // 예외 응답 체크 (Function Code의 최상위 비트가 1)
        if (functionCode and 0x80 != 0) {
            val exceptionCode = response[8]
            return ModbusResponse(
                slaveId = slaveId,
                function = ModbusFunction.values().find { it.code.toInt() == (functionCode and 0x7F) }
                    ?: ModbusFunction.READ_INPUT_REGISTERS,
                data = emptyList(),
                isError = true,
                exceptionCode = exceptionCode
            )
        }

        val byteCount = response[8].toInt() and 0xFF
        val data = mutableListOf<Int>()

        // 레지스터 값 추출 (2바이트씩)
        for (i in 0 until byteCount / 2) {
            val highByte = (response[9 + i * 2].toInt() and 0xFF) shl 8
            val lowByte = response[10 + i * 2].toInt() and 0xFF
            data.add(highByte or lowByte)
        }

        return ModbusResponse(
            slaveId = slaveId,
            function = ModbusFunction.values().find { it.code.toInt() == functionCode }
                ?: ModbusFunction.READ_INPUT_REGISTERS,
            data = data
        )
    }

    private fun buildPDU(request: ModbusRequest): ByteArray {
        return when (request.function) {
            ModbusFunction.READ_INPUT_REGISTERS,
            ModbusFunction.READ_HOLDING_REGISTERS,
            ModbusFunction.READ_DISCRETE_INPUTS,
            ModbusFunction.WRITE_SINGLE_COIL -> {
                byteArrayOf(
                    request.function.code,
                    (request.address shr 8).toByte(),
                    request.address.toByte(),
                    (request.quantity shr 8).toByte(),
                    request.quantity.toByte()
                )
            }
            else -> throw NotImplementedError("Function ${request.function} not implemented")
        }
    }
}