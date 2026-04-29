/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.filesystem.FilesystemDatasetUtils;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.internal.StaticSQLConf;

@Slf4j
@SuppressWarnings("PMD.AvoidLiteralsInIfCondition")
public class PathUtils {
  private static final String DEFAULT_DB = "default";
  public static final String GLUE_TABLE_PREFIX = "table/";

  private static final Pattern MASK_PATTERN = Pattern.compile(
      "(^\\*$|[a-z]+=[^,\\s]+|\\d{4}-\\d{2}-\\d{2}|^\\d+$|part-\\d+[^\\s]+)"
  );

  private static String dataMaskingReplacer(String part) {
    Matcher matcher = MASK_PATTERN.matcher(part);
    StringBuffer sb = new StringBuffer();

    while (matcher.find()) {
      // 在你的逻辑中，匹配到的模式都会被置空
      matcher.appendReplacement(sb, "");
    }
    matcher.appendTail(sb);
    return sb.toString();
  }

  public static DatasetIdentifier fromPath(Path path) {
    // wqt add start
    log.info("wqt fromPath path:{}", path.toString());
    // wqt add end
    String strPath = path.toString();
    List<String> nodes = new ArrayList<>(Arrays.asList(strPath.split("/")));
    if (nodes.size() < 5 || !"user".equals(nodes.get(3))) {
      log.debug("invalid input path: {}", strPath);
      return fromURI(path.toUri());
    }

    for (int i = nodes.size() - 1; i >= 4; i--) {
      String result = dataMaskingReplacer(nodes.get(i));
      if (result.isEmpty()) {
        nodes.remove(i);
      }
    }
    Path fmtPath = new Path(String.join("/", nodes));
    return fromURI(fmtPath.toUri());
  }

  public static DatasetIdentifier fromURI(URI location) {
    // wqt add start
    log.info("wqt fromURI uri:{}", location.toString());
    // wqt add end
    return FilesystemDatasetUtils.fromLocation(location);
  }

  /**
   * Create DatasetIdentifier from CatalogTable, using storage's locationURI if it exists. In other
   * way, use defaultTablePath.
   */
  public static DatasetIdentifier fromCatalogTable(
      CatalogTable catalogTable, SparkSession sparkSession) {
    URI locationUri;
    if (catalogTable.storage() != null && catalogTable.storage().locationUri().isDefined()) {
      locationUri = catalogTable.storage().locationUri().get();
    } else {
      locationUri = getDefaultLocationUri(sparkSession, catalogTable.identifier());
    }
    return fromCatalogTable(catalogTable, sparkSession, locationUri);
  }

  /** Create DatasetIdentifier from CatalogTable, using provided location. */
  @SneakyThrows
  public static DatasetIdentifier fromCatalogTable(
      CatalogTable catalogTable, SparkSession sparkSession, Path location) {
    return fromCatalogTable(catalogTable, sparkSession, location.toUri());
  }

  /** Create DatasetIdentifier from CatalogTable, using provided location. */
  @SneakyThrows
  public static DatasetIdentifier fromCatalogTable(
      CatalogTable catalogTable, SparkSession sparkSession, URI location) {
    // perform URL normalization
    DatasetIdentifier locationDataset = fromURI(location);
    URI locationUri = FilesystemDatasetUtils.toLocation(locationDataset);

    Optional<DatasetIdentifier> symlinkDataset = Optional.empty();

    SparkContext sparkContext = sparkSession.sparkContext();
    SparkConf sparkConf = sparkContext.getConf();
    Configuration hadoopConf = sparkContext.hadoopConfiguration();

    Optional<URI> metastoreUri = getMetastoreUri(sparkContext);
    Optional<String> glueArn = AwsUtils.getGlueArn(sparkConf, hadoopConf);

    if (glueArn.isPresent()) {
      // Even if glue catalog is used, it will have a hive metastore URI
      // Use ARN format 'arn:aws:glue:{region}:{account_id}:table/{database}/{table}'
      String tableName = nameFromTableIdentifier(catalogTable.identifier(), "/");
      symlinkDataset =
          Optional.of(new DatasetIdentifier(GLUE_TABLE_PREFIX + tableName, glueArn.get()));
    } else if (metastoreUri.isPresent()) {
      // dealing with Hive tables
      URI hiveUri = prepareHiveUri(metastoreUri.get());
      String tableName = nameFromTableIdentifier(catalogTable.identifier());
      symlinkDataset = Optional.of(FilesystemDatasetUtils.fromLocationAndName(hiveUri, tableName));
    } else {
      Optional<URI> warehouseLocation =
          getWarehouseLocation(sparkConf, hadoopConf)
              // perform normalization
              .map(FilesystemDatasetUtils::fromLocation)
              .map(FilesystemDatasetUtils::toLocation);

      if (warehouseLocation.isPresent()) {
        URI relativePath = warehouseLocation.get().relativize(locationUri);
        if (!relativePath.equals(locationUri)) {
          // if there is no metastore, and table has custom location,
          // it cannot be accessed via default warehouse location
          String tableName = nameFromTableIdentifier(catalogTable.identifier());
          symlinkDataset =
              Optional.of(
                  FilesystemDatasetUtils.fromLocationAndName(warehouseLocation.get(), tableName));
        }
      }
    }

    if (symlinkDataset.isPresent()) {
      // wqt add start
      // Replace name and namespace with hive table name

      // locationDataset.withSymlink(
      //    symlinkDataset.get().getName(),
      //    symlinkDataset.get().getNamespace(),
      //    DatasetIdentifier.SymlinkType.TABLE);
      DatasetIdentifier fmtLocationDataset = new DatasetIdentifier(symlinkDataset.get().getName(), "Hive");
      fmtLocationDataset.withSymlink(
          locationDataset.getName(),
          locationDataset.getNamespace(),
          DatasetIdentifier.SymlinkType.LOCATION
      );
      log.info("wqt fmtLocationDataset name{}", fmtLocationDataset.getName());
      return fmtLocationDataset;
      // wqt add end
    }

    return locationDataset;
  }

  public static URI getDefaultLocationUri(SparkSession sparkSession, TableIdentifier identifier) {
    return sparkSession.sessionState().catalog().defaultTablePath(identifier);
  }

  public static Path reconstructDefaultLocation(String warehouse, String[] namespace, String name) {
    // wqt add start
    log.info("wqt reconstructDefaultLocation name:{}", name);
    // wqt add end
    String database = null;
    if (namespace.length == 1) {
      // {"database"}
      database = namespace[0];
    } else if (namespace.length > 1) {
      // {"spark_catalog", "database"}
      database = namespace[1];
    }

    // /warehouse/mytable
    if (database == null || database.equals(DEFAULT_DB)) {
      return new Path(warehouse, name);
    }

    // /warehouse/mydb.db/mytable
    return new Path(warehouse, database + ".db", name);
  }

  @SneakyThrows
  public static URI prepareHiveUri(URI uri) {
    return new URI("hive", uri.getAuthority(), null, null, null);
  }

  @SneakyThrows
  private static Optional<URI> getWarehouseLocation(SparkConf sparkConf, Configuration hadoopConf) {
    Optional<String> warehouseLocation =
        SparkConfUtils.findSparkConfigKey(sparkConf, StaticSQLConf.WAREHOUSE_PATH().key());
    if (!warehouseLocation.isPresent()) {
      warehouseLocation =
          SparkConfUtils.findHadoopConfigKey(hadoopConf, "hive.metastore.warehouse.dir");
    }
    return warehouseLocation.map(URI::create);
  }

  private static Optional<URI> getMetastoreUri(SparkContext context) {
    // make sure enableHiveSupport is called
    Optional<String> setting =
        SparkConfUtils.findSparkConfigKey(
            context.getConf(), StaticSQLConf.CATALOG_IMPLEMENTATION().key());
    if (!setting.isPresent() || !"hive".equals(setting.get())) {
      return Optional.empty();
    }
    return SparkConfUtils.getMetastoreUri(context);
  }

  /** Get DatasetIdentifier name in format database.table or table */
  private static String nameFromTableIdentifier(TableIdentifier identifier) {
    return nameFromTableIdentifier(identifier, ".");
  }

  private static String nameFromTableIdentifier(TableIdentifier identifier, String delimiter) {
    // calling `unquotedString` method includes `spark_catalog`, so instead get proper identifier
    // manually
    String name;
    if (identifier.database().isDefined()) {
      // include database in name
      name = identifier.database().get() + delimiter + identifier.table();
    } else {
      // just table name
      name = identifier.table();
    }

    return name;
  }
}
