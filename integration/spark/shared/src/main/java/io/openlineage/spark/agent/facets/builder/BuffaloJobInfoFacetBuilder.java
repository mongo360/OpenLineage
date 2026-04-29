package io.openlineage.spark.agent.facets.builder;

import io.openlineage.spark.agent.facets.BuffaloJobInfoFacet;
import io.openlineage.client.OpenLineage;
import io.openlineage.spark.api.CustomFacetBuilder;
import io.openlineage.spark.api.OpenLineageContext;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.scheduler.SparkListenerEvent;
import java.util.*;
import java.util.function.BiConsumer;

/**
 * {@link CustomFacetBuilder} that adds the {@link BuffaloJobInfoFacet} to a job. This facet is
 * generated for every {@link SparkListenerEvent}.
 */
@Slf4j
public class BuffaloJobInfoFacetBuilder
    extends CustomFacetBuilder<SparkListenerEvent, BuffaloJobInfoFacet> {

  private final OpenLineageContext olContext;

  public BuffaloJobInfoFacetBuilder(OpenLineageContext olContext) {
    this.olContext = olContext;
  }

  @Override
  protected void build(
      SparkListenerEvent event, BiConsumer<String, ? super BuffaloJobInfoFacet> consumer) {
    // wqt add start
    log.debug("wqt BuffaloJobInfoFacetBuilder build");
    // wqt add end

    Map<String, Object> m = new HashMap<>();
    olContext.getSparkContext().ifPresent(
      ctx -> {
        m.put("jobUser", ctx.getConf().get("spark.BEE_USER", "None"));
        m.put("jobLevel", ctx.getConf().get("spark.BEE_BDP_TASK_LEVEL", "30"));
        m.put("jobArgs", ctx.getConf().get("spark.BUFFALO_RB_SCRIPT_ARGS", "None"));
        m.put("jobScriptName", ctx.getConf().get("spark.BUFFALO_RB_SCRIPT_NAME", "None"));
        m.put("jobScriptVersion", ctx.getConf().get("spark.BEE_SCRIPT_V", "None"));
      }
    );

    BuffaloJobInfoFacet buffaloJobInfoFacet = new BuffaloJobInfoFacet(m);
    consumer.accept("jobInfo", buffaloJobInfoFacet);
  }
}

