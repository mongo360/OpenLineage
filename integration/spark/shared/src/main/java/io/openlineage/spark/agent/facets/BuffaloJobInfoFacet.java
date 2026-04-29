package io.openlineage.spark.agent.facets;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.openlineage.client.OpenLineage;
import io.openlineage.spark.agent.Versions;
import java.util.Map;

public class BuffaloJobInfoFacet extends OpenLineage.DefaultJobFacet{
  @JsonProperty("properties")
  @SuppressWarnings("PMD")
  private final Map<String, Object> properties;

  public Map<String, Object> getProperties() {
    return properties;
  }

  public BuffaloJobInfoFacet(Map<String, Object> jobInfos) {
    super(Versions.OPEN_LINEAGE_PRODUCER_URI_BAFFALO, null);
    this.properties = jobInfos;
  }
}
