package com.mpole.twinx_device.transport.modbus.client

import com.mpole.twinx_device.transport.modbus.type.ModbusFunction

data class ModbusResponse(
    val slaveId: Int? = 0,
    val function: ModbusFunction?= null,
    val data: List<Int>? = null,
    val isError: Boolean = false,
    val exceptionCode: Byte? = null
)