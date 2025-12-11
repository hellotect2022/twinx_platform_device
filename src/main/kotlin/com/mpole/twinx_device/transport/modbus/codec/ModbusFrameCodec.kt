package com.mpole.twinx_device.transport.modbus.codec

import com.mpole.twinx_device.transport.modbus.client.ModbusRequest
import com.mpole.twinx_device.transport.modbus.client.ModbusResponse

interface ModbusFrameCodec {
    fun encode(request: ModbusRequest, transactionId: Int): ByteArray
    fun decode(response: ByteArray): ModbusResponse
}