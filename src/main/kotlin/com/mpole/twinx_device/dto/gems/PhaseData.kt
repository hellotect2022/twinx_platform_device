package com.mpole.twinx_device.dto.gems

data class PhaseData(
    var v: Double = 0.0,
    var i: Double = 0.0,
    var w: Double = 0.0,
    var vaReactive: Double = 0.0,
    var va: Double = 0.0,
    var voltUnbalance: Double = 0.0,
    var currentUnbalance: Double = 0.0,
    var phase: Double = 0.0,
    var powerFactor: Double = 0.0,
    var powerTHD: Double = 0.0,
    var demandI: Double = 0.0,
    var maxI: Double = 0.0,
    var demandW: Double = 0.0,
    var maxW: Double = 0.0
)