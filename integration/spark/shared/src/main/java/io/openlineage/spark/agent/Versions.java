/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Properties;

public class Versions {

  public static final URI OPEN_LINEAGE_PRODUCER_URI_BAFFALO = getProducerUriBaffalo();
  
  private static URI getProducerUriBaffalo() {
    // 从系统属性或环境变量中获取taskId
    String taskId = System.getProperty("spark.BUFFALO_ENV_TASK_DEF_ID");
    if (taskId == null || taskId.isEmpty()) {
      taskId = System.getenv("BUFFALO_ENV_TASK_DEF_ID");
    }
    if (taskId == null || taskId.isEmpty()) {
      // 如果无法获取taskId，使用默认值
      taskId = "unknown";
    }
    
    return URI.create(
        String.format(
            "http://dp.jd.com/buffalo/task/detail?env=prod&taskId=%s", taskId));
  }

  public static final URI OPEN_LINEAGE_PRODUCER_URI = getProducerUriBaffalo();

  private static URI getProducerUri() {
    return URI.create(
        String.format(
            "https://github.com/OpenLineage/OpenLineage/tree/%s/integration/spark", getVersion()));
  }

  @SuppressWarnings("PMD")
  public static String getVersion() {
    try {
      Properties properties = new Properties();
      InputStream is = Versions.class.getResourceAsStream("version.properties");
      properties.load(is);
      return properties.getProperty("version");
    } catch (IOException exception) {
      return "main";
    }
  }
}
