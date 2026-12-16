"""
Phase 3 analytical query catalog (Traceability & Cold-Chain mart). Same contract as the SDI / IER catalogs:
every entry feeds one dashboard widget; `baseline` answers it from the transaction-grain facts (reading or
shipment-line star joins), `optimized` from the hourly snapshot / trc.agg_* tables. pipeline.query.runner
times both -> ops.query_log, so the query-performance DE dashboard shows the Phase 3 widgets as well.
"""

CATALOG = [
    # ------------------------------------------------------------ A: excursion heatmaps
    dict(name="TA1_zone_exposure_heatmap", widget="Warehouse-zone exposure heatmap (zone x day, max deviation)",
         dashboard="TRC A Excursion Heatmaps",
         baseline="""
            SELECT z.storage_zone_id, dd.full_date, max(r.temp_dev_c) max_dev_c,
                   sum(r.interval_min) FILTER (WHERE r.temp_breach OR r.humidity_breach) excursion_min
            FROM trc.fact_sensor_reading r JOIN inv.dim_storage_zone z USING (zone_sk)
            JOIN mart.dim_date dd ON dd.date_key = r.date_key
            WHERE r.date_key >= (SELECT max(date_key) FROM trc.fact_sensor_reading) - 100
            GROUP BY ALL ORDER BY 1, 2""",
         optimized="""
            SELECT storage_zone_id, day, max_dev_c, excursion_minutes
            FROM trc.agg_zone_daily
            WHERE day >= (SELECT max(day) FROM trc.agg_zone_daily) - INTERVAL 31 DAY ORDER BY 1, 2"""),
    dict(name="TA2_zone_hour_of_day", widget="Zone x hour-of-day thermal profile (mean / max temperature)",
         dashboard="TRC A Excursion Heatmaps",
         baseline="""
            SELECT z.zone_type, h.hour_label, round(avg(r.temperature_c), 2) avg_temp, max(r.temperature_c) max_temp
            FROM trc.fact_sensor_reading r JOIN inv.dim_storage_zone z USING (zone_sk)
            JOIN trc.dim_hour h USING (hour_key) GROUP BY ALL ORDER BY 1, 2""",
         optimized="""
            SELECT z.zone_type, h.hour_label, round(sum(f.avg_temp_c * f.valid_readings) / sum(f.valid_readings), 2) avg_temp,
                   max(f.max_temp_c) max_temp
            FROM trc.fact_thermal_exposure_hourly f JOIN inv.dim_storage_zone z USING (zone_sk)
            JOIN trc.dim_hour h USING (hour_key) GROUP BY ALL ORDER BY 1, 2"""),
    dict(name="TA3_vehicle_trip_exposure", widget="In-transit vehicle exposure (vehicle x trip hour)",
         dashboard="TRC A Excursion Heatmaps",
         baseline="""
            SELECT v.vehicle_id, v.carrier_name, r.shipment_id,
                   floor((epoch(r.event_ts) - epoch(min(r.event_ts) OVER (PARTITION BY r.vehicle_sk))) / 3600) trip_hour,
                   r.temperature_c, r.temp_dev_c
            FROM trc.fact_sensor_reading r JOIN trc.dim_vehicle v USING (vehicle_sk)
            WHERE r.vehicle_sk <> -1 AND r.date_key >= (SELECT max(date_key) FROM trc.fact_sensor_reading
                                                         WHERE vehicle_sk <> -1) - 7
            ORDER BY 1, 4""",
         optimized="""
            SELECT v.vehicle_id, v.carrier_name, f.shipment_id, f.hour_start, f.max_temp_c, f.max_dev_c
            FROM trc.fact_thermal_exposure_hourly f JOIN trc.dim_vehicle v USING (vehicle_sk)
            WHERE f.vehicle_sk <> -1 AND f.date_key >= (SELECT max(date_key) FROM trc.fact_thermal_exposure_hourly
                                                         WHERE vehicle_sk <> -1) - 7
            ORDER BY 1, 4"""),
    dict(name="TA4_excursion_log", widget="Excursion episodes with exposed packs / value (accumulating snapshot)",
         dashboard="TRC A Excursion Heatmaps",
         baseline="""
            SELECT e.excursion_id, p.asset_type, p.excursion_type, p.severity, p.status, d.device_id, e.shipment_id,
                   e.start_ts, e.duration_min, e.peak_dev, e.packs_exposed, e.value_exposed_usd
            FROM trc.fact_excursion_event e JOIN trc.dim_excursion_profile p USING (excursion_profile_sk)
            JOIN trc.dim_device d USING (device_sk) ORDER BY e.start_ts DESC LIMIT 200"""),
    # ------------------------------------------------------------ B: carrier OTIF & freight efficiency
    dict(name="TB1_carrier_otif", widget="Carrier OTIF / on-time / in-full scorecard",
         dashboard="TRC B Carrier OTIF & Freight",
         baseline="""
            SELECT c.carrier_name, f.transport_mode, count(*) lines,
                   round(100.0 * avg(f.otif::INT), 2) otif_pct, round(100.0 * avg(f.on_time::INT), 2) on_time_pct,
                   round(100.0 * avg(f.in_full::INT), 2) in_full_pct
            FROM trc.fact_shipment_traceability f JOIN inv.dim_carrier c USING (carrier_sk) GROUP BY ALL ORDER BY 4 DESC""",
         optimized="""
            SELECT carrier_name, transport_mode, sum(lines) lines, round(100.0 * sum(otif_lines) / sum(lines), 2) otif_pct,
                   round(100.0 * sum(on_time_lines) / sum(lines), 2) on_time_pct,
                   round(100.0 * sum(in_full_lines) / sum(lines), 2) in_full_pct
            FROM trc.agg_carrier_monthly GROUP BY ALL ORDER BY 4 DESC"""),
    dict(name="TB2_freight_efficiency", widget="Freight cost per pack / per 1,000 pack-miles by carrier x mode (monthly)",
         dashboard="TRC B Carrier OTIF & Freight",
         baseline="""
            SELECT dd.month_start, c.carrier_name, f.transport_mode,
                   sum(f.freight_cost_usd) / sum(f.shipped_packs) per_pack,
                   1000 * sum(f.freight_cost_usd) / sum(f.shipped_packs * f.distance_miles) per_1k_pack_miles
            FROM trc.fact_shipment_traceability f JOIN inv.dim_carrier c USING (carrier_sk)
            JOIN mart.dim_date dd ON dd.date_key = f.dispatch_date_key GROUP BY ALL ORDER BY 1, 2""",
         optimized="""
            SELECT month_start, carrier_name, transport_mode, freight_per_pack_usd, freight_per_1k_pack_miles_usd
            FROM trc.agg_carrier_monthly ORDER BY 1, 2"""),
    dict(name="TB3_otif_failure_reasons", widget="OTIF failures by exception reason x carrier",
         dashboard="TRC B Carrier OTIF & Freight",
         baseline="""
            SELECT c.carrier_name, f.exception_reason, count(*) lines, sum(f.short_packs + f.damaged_packs) packs_lost
            FROM trc.fact_shipment_traceability f JOIN inv.dim_carrier c USING (carrier_sk)
            WHERE NOT f.otif GROUP BY ALL ORDER BY 3 DESC"""),
    # ------------------------------------------------------------ traceability drill-across
    dict(name="TC1_batch_cold_chain_trace", widget="Batch -> shipment -> vehicle -> warehouse with cold-chain verdict",
         dashboard="TRC C Traceability",
         baseline="""
            SELECT b.production_batch_id, pl.plant_name, f.shipment_id, v.vehicle_id, c.carrier_name, w.warehouse_id,
                   f.cold_chain_status, f.max_temp_c, f.excursion_minutes, f.mkt_c
            FROM trc.fact_shipment_traceability f JOIN inv.dim_batch b USING (batch_sk)
            JOIN inv.dim_plant pl USING (plant_sk) JOIN inv.dim_carrier c USING (carrier_sk)
            JOIN inv.dim_warehouse w USING (warehouse_sk) LEFT JOIN trc.dim_vehicle v USING (vehicle_sk)
            WHERE f.cold_chain_status LIKE 'Excursion%' OR f.cold_chain_required ORDER BY f.excursion_minutes DESC NULLS LAST
            LIMIT 100"""),
    dict(name="TC2_validation_outcomes", widget="Dynamic range validation outcomes by logger type (DWH vs device)",
         dashboard="TRC C Traceability",
         baseline="""
            SELECT d.asset_type, p.validation, count(*) readings
            FROM trc.fact_sensor_reading r JOIN trc.dim_device d USING (device_sk)
            JOIN trc.dim_reading_profile p USING (reading_profile_sk) GROUP BY ALL ORDER BY 1, 3 DESC"""),
]
