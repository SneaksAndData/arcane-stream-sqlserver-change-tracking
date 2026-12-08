package com.sneaksanddata.arcane.sql_server_change_tracking
package tests.integration

import models.app.MicrosoftSqlServerPluginStreamContext
import tests.common.Common
import tests.integration.Fixtures.initialSchema

import com.sneaksanddata.arcane.framework.services.iceberg.base.SinkEntityManager
import com.sneaksanddata.arcane.framework.services.mssql.versioning.MsSqlWatermark
import com.sneaksanddata.arcane.framework.testkit.iceberg.TestEntityManager
import com.sneaksanddata.arcane.framework.testkit.setups.FrameworkTestSetup.prepareWatermark
import com.sneaksanddata.arcane.framework.testkit.verifications.FrameworkVerificationUtilities.{
  IntStrDecoder,
  IntStrStrDecoder,
  readTarget
}
import com.sneaksanddata.arcane.framework.testkit.zioutils.ZKit.{liveSeed, runOrFail}
import zio.metrics.connectors.MetricsConfig
import zio.metrics.connectors.datadog.DatadogPublisherConfig
import zio.metrics.connectors.statsd.DatagramSocketConfig
import zio.test.TestAspect.timeout
import zio.test.{Spec, TestAspect, TestEnvironment, TestSystem, ZIOSpecDefault, assertTrue}
import zio.{Duration, Scope, ZIO, ZLayer}

import java.sql.ResultSet
import java.util.UUID

object SchemaMigrationTests extends ZIOSpecDefault:

  private def getStreamContext(sourceTableName: String, targetTableName: String) =
    MicrosoftSqlServerPluginStreamContext(streamContextStr(sourceTableName, targetTableName))

  private def getStreamContextLayer(context: MicrosoftSqlServerPluginStreamContext) =
    ZLayer.succeed[MicrosoftSqlServerPluginStreamContext](context) ++ ZLayer
      .succeed[DatagramSocketConfig](context) ++ ZLayer
      .succeed[MetricsConfig](context) ++ ZLayer.succeed(DatadogPublisherConfig())

  private val dbName = "SchemaMigrationTests"

  private def streamContextStr(sourceTableName: String, targetTableName: String) =
    s"""
       {
       |  "observability": {
       |    "metricTags": {}
       |  },
       |  "staging": {
       |    "table": {
       |      "maxRowsPerFile": 10000,
       |      "stagingCatalogName": "iceberg",
       |      "stagingSchemaName": "test",
       |      "isUnifiedSchema": true
       |    },
       |    "icebergCatalog": {
       |      "catalogProperties": {},
       |      "catalogUri": "http://localhost:20001/catalog",
       |      "namespace": "test",
       |      "warehouse": "demo",
       |      "maxCatalogInstanceLifetime": "3500 second"
       |    }
       |  },
       |  "streamMode": {
       |    "backfill": {
       |      "backfillBehavior": "Overwrite",
       |      "backfillStartDate": "2026-01-01T00:00:00Z"
       |    },
       |    "changeCapture": {
       |      "changeCaptureInterval": "5 second",
       |      "changeCaptureJitterVariance": 0.1,
       |      "changeCaptureJitterSeed": 0,
       |      "changeCaptureRangeLimit": 10
       |    }
       |  },
       |  "sink": {
       |    "mergeServiceClient": {
       |      "connectionUrl": "jdbc:trino://localhost:8080",
       |      "credentialType": {
       |          "basic": {}
       |      },
       |      "extraConnectionParameters": {
       |        "clientTags": "test"
       |      },
       |      "queryRetryMode": {
       |        "never": {}
       |      },
       |      "queryRetryBaseDuration": "100 millisecond",
       |      "queryRetryOnMessageContents": [],
       |      "queryRetryScaleFactor": 0.1,
       |      "queryRetryMaxAttempts": 3
       |    },
       |    "targetTableProperties": {
       |      "format": "PARQUET",
       |      "sortedBy": [],
       |      "parquetBloomFilterColumns": []
       |    },
       |    "targetTableFullName": "$targetTableName",
       |    "maintenanceSettings": {
       |      "targetOptimizeSettings": {
       |        "batchThreshold": 60,
       |        "fileSizeThreshold": "512MB"
       |      },
       |      "targetOrphanFilesExpirationSettings": {
       |        "batchThreshold": 60,
       |        "retentionThreshold": "6h"
       |      },
       |      "targetSnapshotExpirationSettings": {
       |        "batchThreshold": 60,
       |        "retentionThreshold": "6h"
       |      },
       |      "targetAnalyzeSettings": {
       |        "includedColumns": [],
       |        "batchThreshold": 60
       |      }
       |    },
       |    "icebergCatalog": {
       |      "catalogProperties": {},
       |      "catalogUri": "http://localhost:20001/catalog",
       |      "namespace": "test",
       |      "warehouse": "demo",
       |      "maxCatalogInstanceLifetime": "3500 second"
       |    }
       |  },
       |  "throughput": {
       |    "shaperImpl": {
       |      "memoryBound": {
       |        "fallbackStringTypeSizeEstimate": 50,
       |        "objectTypeSizeEstimate": 4096,
       |        "chunkCostScale": 1,
       |        "chunkCostMax": 2,
       |        "tableRowCountWeight": 0.05,
       |        "tableSizeWeight": 0.05,
       |        "tableSizeScaleFactor": 2,
       |        "chunkSizeCap": 1000000,
       |        "maxStatisticsAge": 604800
       |      }
       |    },
       |    "advisedRate": "1000 per 1 second",
       |    "advisedBurst": 1000,
       |    "advisedChunkSize": 1
       |  },
       |  "source": {
       |    "configuration": {
       |      "extraConnectionParameters": {
       |        "databaseName": "$dbName"
       |      },
       |      "schemaName": "dbo",
       |      "backfillShardSchemaName": "shards",
       |      "tableName": "$sourceTableName",
       |      "fetchSize": 128
       |    },
       |    "buffering": {
       |      "enabled": false,
       |      "strategy": {}
       |    },
       |    "modifications": {
       |      "supported": {}
       |    }
       |  }
       |}""".stripMargin

  // sbt's layered classloaders hide the JDBC driver from DriverManager's ServiceLoader lookup
  private val registerDrivers = ZIO.attempt {
    java.sql.DriverManager.registerDriver(new io.trino.jdbc.TrinoDriver())
    java.sql.DriverManager.registerDriver(new com.microsoft.sqlserver.jdbc.SQLServerDriver())
  }

  private def before(sourceTableName: String, targetTableName: String) =
    TestAspect.before(
      registerDrivers *> liveSeed *> Fixtures.withFreshTablesZIO(dbName, sourceTableName, targetTableName)
    )

  private def runMigration(context: MicrosoftSqlServerPluginStreamContext) =
    for
      _        <- TestSystem.putEnv("STREAMCONTEXT__RUNMODE", "migrate")
      migrator <- Common.getTestApp(Duration.fromSeconds(10), getStreamContextLayer(context)).fork
      _        <- migrator.runOrFail(Duration.fromSeconds(5)).ensuring(migrator.interrupt)
      _        <- TestSystem.putEnv("STREAMCONTEXT__RUNMODE", "stream")
    yield ()

  def spec: Spec[TestEnvironment & Scope, Any] = suite("SchemaMigrationTests")(
    {
      val runId           = UUID.randomUUID().toString.replace("-", "_")
      val sourceTableName = s"schema_evolution_insert_$runId"
      val targetTableName = s"iceberg.test.schema_evolution_insert_$runId"

      test("handle the schema migration (column insertions)") {
        val streamingData  = List.range(1, 4).map(i => (i, s"Test$i"))
        val afterEvolution = List.range(4, 7).map(i => (i, s"Test$i", s"Updated $i"))

        val afterEvolutionExpected = List.range(1, 4).map(i => (i, s"Test$i", null))
          ++ List.range(4, 7).map(i => (i, s"Test$i", s"Updated $i"))

        for {
          context       <- ZIO.succeed(getStreamContext(sourceTableName, targetTableName))
          entityManager <- ZIO.service[SinkEntityManager]
          _ <- prepareWatermark(
            targetTableName.split("\\.").last,
            initialSchema,
            MsSqlWatermark.epoch
          )

          // migrate from nothing to latest
          _ <- runMigration(context)

          sourceConnection <- ZIO.succeed(Fixtures.getConnection)

          // launch stream and wait for it to create target with streamingData rows (initial table)
          streamRunner <- Common.getTestApp(Duration.fromSeconds(15), getStreamContextLayer(context)).fork
          _            <- Common.insertData(dbName, sourceConnection, sourceTableName, streamingData)

          _ <- ZIO.sleep(Duration.fromSeconds(5))
          _ <- streamRunner.runOrFail(Duration.fromSeconds(10)).ensuring(streamRunner.interrupt)

          // update SOURCE (SQL) schema with a new column
          _ <- Common.addColumns(dbName, sourceConnection, sourceTableName, "NewName VARCHAR(100)")
          // let it propagate
          _ <- Common.waitForColumns(dbName, sourceConnection, sourceTableName, 3)
          // INSERT data with a new schema
          _ <- Common.insertUpdatedData(dbName, sourceConnection, sourceTableName, afterEvolution)

          // restart the stream so a fresh source picks up the schema change (SQL Server sources
          // cannot observe schema changes mid-stream and require a restart)
          streamRunnerAfterSchemaChange <- Common
            .getTestApp(Duration.fromSeconds(15), getStreamContextLayer(context))
            .fork
          _ <- streamRunnerAfterSchemaChange
            .runOrFail(Duration.fromSeconds(10))
            .ensuring(streamRunnerAfterSchemaChange.interrupt)

          // read target table after schema migration
          afterStream <- readTarget(
            context.sink.targetTableFullName,
            "Id, Name, NewName",
            (rs: ResultSet) => (rs.getInt(1), rs.getString(2), rs.getString(3))
          )
        } yield assertTrue(
          afterStream.sorted == afterEvolutionExpected
        )
      }.provideLayer(TestEntityManager.sinkEntityManagerLayer)
        @@ before(sourceTableName, targetTableName)
    }, {
      val runId           = UUID.randomUUID().toString.replace("-", "_")
      val sourceTableName = s"schema_evolution_delete_$runId"
      val targetTableName = s"iceberg.test.schema_evolution_delete_$runId"

      test("handle the schema migration (column deletions)") {
        val streamingData  = List.range(1, 4).map(i => (i, s"Test$i", s"Updated $i"))
        val afterEvolution = List.range(4, 7).map(i => (i, s"Test$i"))

        val afterEvolutionExpected = streamingData ++ List.range(4, 7).map(i => (i, s"Test$i", null))

        for {
          context       <- ZIO.succeed(getStreamContext(sourceTableName, targetTableName))
          entityManager <- ZIO.service[SinkEntityManager]
          _ <- prepareWatermark(
            targetTableName.split("\\.").last,
            initialSchema,
            MsSqlWatermark.epoch
          )
          // manually migrate
          _ <- runMigration(context)

          sourceConnection <- ZIO.succeed(Fixtures.getConnection)
          _                <- Common.addColumns(dbName, sourceConnection, sourceTableName, "NewName VARCHAR(100)")

          // launch stream while the source still has NewName, and stop it once the initial rows are processed
          streamRunner <- Common.getTestApp(Duration.fromSeconds(15), getStreamContextLayer(context)).fork
          _            <- Common.insertUpdatedData(dbName, sourceConnection, sourceTableName, streamingData)

          _ <- streamRunner.runOrFail(Duration.fromSeconds(10)).ensuring(streamRunner.interrupt)

          // update SOURCE (SQL) schema by removing the column
          _ <- Common.removeColumns(dbName, sourceConnection, sourceTableName, "NewName")
          // let it propagate
          _ <- Common.waitForColumns(dbName, sourceConnection, sourceTableName, 2)

          _ <- Common.insertData(dbName, sourceConnection, sourceTableName, afterEvolution)

          // restart the stream so a fresh source picks up the schema change (SQL Server sources
          // cannot observe schema changes mid-stream and require a restart)
          streamRunnerAfterSchemaChange <- Common
            .getTestApp(Duration.fromSeconds(15), getStreamContextLayer(context))
            .fork
          _ <- streamRunnerAfterSchemaChange
            .runOrFail(Duration.fromSeconds(10))
            .ensuring(streamRunnerAfterSchemaChange.interrupt)

          afterEvolution <- readTarget(
            context.sink.targetTableFullName,
            "Id, Name, NewName",
            IntStrStrDecoder
          )

        } yield assertTrue(
          afterEvolution.sorted == afterEvolutionExpected
        )
      }.provideLayer(TestEntityManager.sinkEntityManagerLayer)
        @@ before(sourceTableName, targetTableName)
    }
  ) @@ timeout(zio.Duration.fromSeconds(180)) @@ TestAspect.withLiveClock @@ TestAspect.sequential
