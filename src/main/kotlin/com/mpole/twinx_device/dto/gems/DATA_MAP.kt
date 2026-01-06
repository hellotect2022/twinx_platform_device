package com.mpole.twinx_device.dto.gems

object DATA_MAP {

    // --------------------------------------------------
    // All Measurement table (2420)
    // --------------------------------------------------
    val DATA_MAP_2420_ADDRESS_LIST: List<Int> = listOf(2420, 2484, 2548, 2612, 2676, 2740, 2804, 2868, 2932, 2996, 3060, 3124)

    val DATA_MAP_2420: List<DataMapItem> = listOf(
        DataMapItem("type", "type", "UINT16", 1, 1, "O"),
        DataMapItem("leakageCurrent", "leakage current", "UINT16", 1, 1, "mA"),
        DataMapItem("current", "current (total)", "UINT32", 100, 2, "A"),
        DataMapItem("w", "W (total)", "INT32", 1, 2, "W"),
//        DataMapItem("var", "VAR (total)", "INT32", 1, 2, "VAR"),
//        DataMapItem("va", "VA (total)", "UINT32", 1, 2, "VA"),
//        DataMapItem("pf_average", "PF average", "INT16", 100, 1, "%"),
//        DataMapItem("reserved 131", "reserved 131", "UINT16", 1, 1, ""),
//        DataMapItem("current_unbalance", "current unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("thd_average", "I THD average", "UINT16", 100, 1, "%"),
//        DataMapItem("IGR", "IGR", "UINT16", 10, 1, "A"),
//        DataMapItem("IGC", "IGC", "UINT16", 10, 1, "A"),
//
//        DataMapItem("v_r", "V1", "UINT32", 100, 2, "V"),
//        DataMapItem("i_r", "I1", "UINT32", 100, 2, "A"),
//        DataMapItem("w_r", "W (Phase 1)", "INT32", 1, 2, "W"),
//        DataMapItem("var_r", "VAR", "INT32", 1, 2, "VAR"),
//        DataMapItem("va_r", "VA", "UINT32", 1, 2, "VA"),
//        DataMapItem("volt_unbalance_r", "volt unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("current_unbalance_r", "current unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("phase_r", "phase (Phase 1)", "UINT16", 100, 1, "°"),
//        DataMapItem("power_factor_r", "power Factor (Phase 1)", "INT16", 100, 1, "%"),
//        DataMapItem("power_thd_r", "I1 THD", "UINT16", 100, 1, "%"),
//        DataMapItem("reserved_r", "reserved (1-1)", "UINT16", 1, 1, ""),
//
//        DataMapItem("v_s", "V2", "UINT32", 100, 2, "V"),
//        DataMapItem("i_s", "I2", "UINT32", 100, 2, "A"),
//        DataMapItem("w_s", "W (Phase 2)", "INT32", 1, 2, "W"),
//        DataMapItem("var_s", "VAR", "INT32", 1, 2, "VAR"),
//        DataMapItem("va_s", "VA", "UINT32", 1, 2, "VA"),
//        DataMapItem("volt_unbalance_s", "volt unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("current_unbalance_s", "current unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("phase_s", "phase (Phase 2)", "UINT16", 100, 1, "°"),
//        DataMapItem("power_factor_s", "power Factor (Phase 2)", "INT16", 100, 1, "%"),
//        DataMapItem("power_thd_s", "I2 THD", "UINT16", 100, 1, "%"),
//        DataMapItem("reserved_s", "reserved (1-2)", "UINT16", 1, 1, ""),
//
//        DataMapItem("v_t", "V3", "UINT32", 100, 2, "V"),
//        DataMapItem("i_t", "I3", "UINT32", 100, 2, "A"),
//        DataMapItem("w_t", "W (Phase 3)", "INT32", 1, 2, "W"),
//        DataMapItem("var_t", "VAR", "INT32", 1, 2, "VAR"),
//        DataMapItem("va_t", "VA", "UINT32", 1, 2, "VA"),
//        DataMapItem("volt_unbalance_t", "volt unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("current_unbalance_t", "current unbalance", "UINT16", 100, 1, "%"),
//        DataMapItem("phase_t", "phase (Phase 3)", "UINT16", 100, 1, "°"),
//        DataMapItem("power_factor_t", "power Factor (Phase 3)", "INT16", 100, 1, "%"),
//        DataMapItem("power_thd_t", "I3 THD", "UINT16", 100, 1, "%"),
//        DataMapItem("reserved_t", "reserved (1-3)", "INT16", 1, 1, "")
    )

    // --------------------------------------------------
    // Demand Table (6000)
    // --------------------------------------------------
    val DATA_MAP_6000_ADDRESS_LIST: List<Int> = listOf(6000, 6034, 6068, 6102, 6136, 6170, 6204, 6238, 6272, 6306, 6340, 6374)

    val DATA_MAP_6000: List<DataMapItem> = listOf(
        DataMapItem("demand_i_r", "Demand I #1", "UINT32", 100, 2, "A"),
        DataMapItem("max_i_r", "Max I #1", "UINT32", 100, 2, "A"),
        DataMapItem("demand_w_r", "Demand W #1", "INT32", 1, 2, "W"),
        DataMapItem("max_w_r", "Max W #1", "INT32", 1, 2, "W"),

        DataMapItem("demand_i_s", "Demand I #2", "UINT32", 100, 2, "A"),
        DataMapItem("max_i_s", "Max I #2", "UINT32", 100, 2, "A"),
        DataMapItem("demand_w_s", "Demand W #2", "INT32", 1, 2, "W"),
        DataMapItem("max_w_s", "Max W #2", "INT32", 1, 2, "W"),

        DataMapItem("demand_i_t", "Demand I #3", "UINT32", 100, 2, "A"),
        DataMapItem("max_i_t", "Max I #3", "UINT32", 100, 2, "A"),
        DataMapItem("demand_w_t", "Demand W #3", "INT32", 1, 2, "W"),
        DataMapItem("max_w_t", "Max W #3", "INT32", 1, 2, "W"),

        DataMapItem("demand_i_total", "Demand total I", "UINT32", 100, 2, "A"),
        DataMapItem("max_i_total", "Demand total Max I", "UINT32", 100, 2, "A"),
        DataMapItem("demand_w_total", "Demand total W", "INT32", 1, 2, "W"),
        DataMapItem("max_w_total", "Demand total Max W", "INT32", 1, 2, "W"),
        DataMapItem("prediction_w_total", "Demand total W prediction", "INT32", 1, 2, "W")
    )

    // --------------------------------------------------
    // Received KWh table (8000)
    // --------------------------------------------------
    val DATA_MAP_8000_ADDRESS_LIST: List<Int> = listOf(8000, 8018, 8036, 8054, 8072, 8090, 8108, 8126, 8144, 8162, 8180, 8198)

    val DATA_MAP_8000: List<DataMapItem> = listOf(
        DataMapItem("kWhSum", "KWh sum", "UINT32", 10, 2, "KWh"),
        DataMapItem("kWhThisMonth", "KWh this month", "UINT32", 10, 2, "KWh"),
        DataMapItem("kWhLastMonth", "KWh last month", "UINT32", 10, 2, "KWh"),

//        DataMapItem("kVArhSum", "KVARh sum", "UINT32", 10, 2, "KVARh"),
//        DataMapItem("kVArhThisMonth", "KVARh this month", "UINT32", 10, 2, "KVARh"),
//        DataMapItem("kVArhLastMonth", "KVARh last month", "UINT32", 10, 2, "KVARh"),
//
//        DataMapItem("kVAhSum", "KVAh sum", "UINT32", 10, 2, "KVAh"),
//        DataMapItem("kVAhThisMonth", "KVAh this month", "UINT32", 10, 2, "KVAh"),
//        DataMapItem("kVAhLastMonth", "KVAh last month", "UINT32", 10, 2, "KVAh")
    )

    // --------------------------------------------------
    // gems3500., export energy (9000)
    // --------------------------------------------------
    // #1, #2, #3, #4, #5, #6, #7, #8, #9, #10, #11, #12,
    val DATA_MAP_9000_ADDRESS_LIST: List<Int> = listOf(9000, 9004, 9008, 9012, 9016, 9020, 9024, 9028, 9032, 9036, 9040, 9044)

    val DATA_MAP_9000: List<DataMapItem> = listOf(
        DataMapItem("exportKWhSum", "export KWh sum", "UINT32", 10, 2, "KWh"),
        DataMapItem("exportKVarhSum", "export KVARh sum", "UINT32", 10, 2, "KVARh")
    )

}