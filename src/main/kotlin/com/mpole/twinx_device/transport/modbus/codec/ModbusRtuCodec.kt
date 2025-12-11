package com.mpole.twinx_device.transport.modbus.codec

import com.mpole.twinx_device.transport.modbus.type.ModbusFunction
import com.mpole.twinx_device.transport.modbus.client.ModbusRequest
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse

class ModbusRtuCodec : ModbusFrameCodec {
    override fun encode(request: ModbusRequest, transactionId: Int): ByteArray {
        val pdu = buildPDU(request)
        val frame = ByteArray(pdu.size + 3)

        // RTU Frame: Slave ID + PDU + CRC
        frame[0] = request.slaveId.toByte()
        System.arraycopy(pdu, 0, frame, 1, pdu.size)

        // CRC 계산 (마지막 2바이트 제외)
        val crc = ModbusCRC.calculate(frame.copyOfRange(0, frame.size - 2))
        frame[frame.size - 2] = crc.toByte()                  // CRC Low
        frame[frame.size - 1] = (crc shr 8).toByte()          // CRC High

        return frame
    }

    override fun decode(response: ByteArray): ModbusResponse {
        if (response.size < 5) {
            throw IllegalArgumentException("Invalid Modbus RTU response length")
        }

        // CRC 검증 CRC Low +(or) CRC HIGH Little EDIAN  CRC HIGH, CRC LOW 로 넘어옴
        val receivedCrc = ((response[response.size - 1].toInt() and 0xFF) shl 8) or
                (response[response.size - 2].toInt() and 0xFF)
        val calculatedCrc = ModbusCRC.calculate(response.copyOfRange(0, response.size - 2))

        if (receivedCrc != calculatedCrc) {
            throw IllegalArgumentException("CRC mismatch: received=$receivedCrc, calculated=$calculatedCrc")
        }

        val slaveId = response[0].toInt() and 0xFF
        val functionCode = response[1].toInt() and 0xFF

        // 예외 응답 체크
        if (functionCode and 0x80 != 0) {
            val exceptionCode = response[2]
            return ModbusResponse(
                slaveId = slaveId,
                function = ModbusFunction.values().find { it.code.toInt() == (functionCode and 0x7F) }
                    ?: ModbusFunction.READ_INPUT_REGISTERS,
                data = emptyList(),
                isError = true,
                exceptionCode = exceptionCode
            )
        }

        val byteCount = response[2].toInt() and 0xFF
        val data = mutableListOf<Int>()

        // 레지스터 값 추출
        for (i in 0 until byteCount / 2) {
            val highByte = (response[3 + i * 2].toInt() and 0xFF) shl 8
            val lowByte = response[4 + i * 2].toInt() and 0xFF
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
            ModbusFunction.READ_HOLDING_REGISTERS -> {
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