package com.kuladeep.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.types.Row;
import org.apache.flink.streaming.api.datastream.DataStream;

public class App {
    @SuppressWarnings("deprecation")
    public static void main(String[] args) throws Exception {

        // --- Execution Environment ---
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000); // 1 min checkpointing
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.getCheckpointConfig().setCheckpointTimeout(600000);
        env.setParallelism(4);

        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env, settings);

        // --- Register UDF for validation ---
        tEnv.createTemporarySystemFunction("validate_not_null", new ValidationUdf());


        // --- Register Hive Catalog (Catalog API) ---
        Catalog hiveCatalog = new org.apache.flink.table.catalog.hive.HiveCatalog(
            "myhive",              // catalog name
            "default",             // default database
            "/etc/hive/conf",     // hive-conf dir
            "3.1.3"                // Hive version
        );
        tEnv.registerCatalog("myhive", hiveCatalog);
        tEnv.useCatalog("myhive");

        // --- Kafka Source ---
        tEnv.executeSql(
            "CREATE TABLE kafka_source (" +
                "sys_id STRING," +
                "number STRING," +
                "short_description STRING," +
                "opened_at TIMESTAMP(3)," +
                "priority STRING," +
                "`timestamp` TIMESTAMP(3) METADATA FROM 'timestamp'," +
                "WATERMARK FOR opened_at AS opened_at - INTERVAL '5' SECOND" +
            ") WITH (" +
                "'connector' = 'kafka'," +
                "'topic' = 'servicenow_topic'," +
                "'properties.bootstrap.servers' = 'kafka-broker:9092'," +
                "'properties.group.id' = 'flink_consumer_group'," +
                "'scan.startup.mode' = 'earliest-offset'," +
                "'format' = 'json'," +
                "'json.fail-on-missing-field' = 'false'," +
                "'json.ignore-parse-errors' = 'true'" +
            ")"
        );

        // --- Hive Table Sink ---
        tEnv.executeSql(
            "CREATE TABLE IF NOT EXISTS default.servicenow_incidents (" +
                "sys_id STRING," +
                "number STRING," +
                "short_description STRING," +
                "opened_at TIMESTAMP(3)," +
                "priority STRING," +
                "dt STRING" +
            ") PARTITIONED BY (dt)" +
            "STORED AS PARQUET" +
            "TBLPROPERTIES (" +
                "'sink.partition-commit.policy.kind' = 'metastore,success-file'," +
                "'sink.partition-commit.delay' = '1 min'" +
            ")"
        );

        // --- Transformations: Validation + Partition Column ---
        Table validated = tEnv.sqlQuery(
            "SELECT" +
                "validate_not_null(sys_id, 'sys_id') AS sys_id," +
                "validate_not_null(number, 'number') AS number," +
                "short_description," +
                "opened_at," +
                "priority," +
                "DATE_FORMAT(opened_at, 'yyyy-MM-dd') AS dt" +
            "FROM kafka_source"
        );

        // --- Main Sink with StatementSet ---
        StatementSet stmtSet = tEnv.createStatementSet();
        stmtSet.addInsertSql("INSERT INTO default.servicenow_incidents SELECT * FROM " + validated);
        stmtSet.execute();

        // If you don’t need StatementSet, replace the sink/insert with:

        // tEnv.executeSql("""
        //     INSERT INTO default.servicenow_incidents
        //     SELECT
        //         validate_not_null(sys_id, 'sys_id') AS sys_id,
        //         validate_not_null(number, 'number') AS number,
        //         short_description,
        //         opened_at,
        //         priority,
        //         DATE_FORMAT(opened_at, 'yyyy-MM-dd') AS dt
        //     FROM kafka_source
        // """);

        // --- Expose as DataStream<Row> (Changelog) ---
        DataStream<Row> rowStream = tEnv.toDataStream(validated);
        rowStream.print(); // debug only
    }
// --- Validation UDF ---
public static class ValidationUdf extends ScalarFunction {
    public String eval(String value, String fieldName) {
        if (value == null || value.trim().isEmpty()) {
            throw new RuntimeException("Null or empty value for required field: " + fieldName);
        }
        return value;
    }
}
}