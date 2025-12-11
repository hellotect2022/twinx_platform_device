package com.mpole.twinx_device.transport.modbus.client

import com.mpole.twinx_device.transport.modbus.type.ModbusFunction

data class ModbusRequest(
    val slaveId: Int,
    val function: ModbusFunction,
    val address: Int,
    val quantity: Int,
    val values: List<Int> = emptyList()
)
