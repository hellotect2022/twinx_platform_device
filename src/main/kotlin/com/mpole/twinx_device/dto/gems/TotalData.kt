package com.mpole.twinx_device.dto.gems

data class TotalData(
    var feederNumber: Int = 0,
    var type: String = "",
    var leakageCurrent: Double = 0.0,
    var current: Double = 0.0,
    var w: Double = 0.0,
//    var vaReactive: Double = 0.0, // 'var'는 Kotlin 예약어와 충돌할 수 있으나, 변수명으로는 사용 가능합니다.
//    var va: Double = 0.0,
//    var pfAverage: Double = 0.0,
//    var currentUnbalance: Double = 0.0,
//    var thdAverage: Double = 0.0,
//    var demandI: Double = 0.0,
//    var maxI: Double = 0.0,
//    var demandW: Double = 0.0,
//    var maxW: Double = 0.0,
//    var wPrediction: Double = 0.0,
    var kWhSum: Double = 0.0,
    var kWhThisMonth: Double = 0.0,
    var kWhLastMonth: Double = 0.0,
//    var kVArhSum: Double = 0.0,
//    var kVArhThisMonth: Double = 0.0,
//    var kVArhLastMonth: Double = 0.0,
//    var kVAhSum: Double = 0.0,
//    var kVAhThisMonth: Double = 0.0,
//    var kVAhLastMonth: Double = 0.0,
//    var exportKWhSum: Double = 0.0,
//    var exportKVarhSum: Double = 0.0
)