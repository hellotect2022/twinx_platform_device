package com.mpole.twinx_device.transport.modbus.config

import com.mpole.twinx_device.transport.modbus.type.ModbusProtocol

data class ModbusConfig(
    val host: String,
    val port: Int,
    val protocol: ModbusProtocol = ModbusProtocol.TCP,
    val timeout: Long = 3000L,
    val retries: Int = 3,
    val defaultSlaveId: Int = 1
)