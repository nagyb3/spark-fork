/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.status.api.v1

import com.fasterxml.jackson.databind.JsonNode

import org.apache.spark.SparkFunSuite
import org.apache.spark.shuffle.RecordProcessTimeHistogram
import org.apache.spark.status.TaskDataWrapper

class ShuffleReadMetricsSuite extends SparkFunSuite {

  private val mapper = new JacksonMessageWriter().mapper

  private def taskShuffleReadMetrics(
      recordsProcessTime: Long,
      recordProcessTimeHistogram: Map[Long, Long],
      blocksFetchedSource: Map[Long, Long] = Map.empty,
      firstBlockReadTimeSource: Map[Long, Long] = Map.empty,
      lastBlockReadTimeSource: Map[Long, Long] = Map.empty): ShuffleReadMetrics = {
    // The status store keeps the summary of a task's histogram, computed once.
    val (samples, percentiles) = RecordProcessTimeHistogram.summarize(recordProcessTimeHistogram)
    new TaskDataWrapper(
      1L, 0, 0, 0, 0L, 0L, 0L,
      "1", "host", "SUCCESS", "ANY", false, Nil, None, true,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
      0, recordsProcessTime, Map.empty[Long, Long], blocksFetchedSource, Map.empty[Long, Long],
      Map.empty[Long, Long], samples, percentiles, Map.empty[String, Long],
      firstBlockReadTimeSource, lastBlockReadTimeSource, 0, 0, 0,
      0, 0
    ).toApi.taskMetrics.get.shuffleReadMetrics
  }

  test("task list reports the total records process time and record time percentiles") {
    val histogram = (1 to 100)
      .map(i => RecordProcessTimeHistogram.bucket(i * 1000L))
      .groupMapReduce(identity)(_ => 1L)(_ + _)
    val json = mapper.valueToTree[JsonNode](taskShuffleReadMetrics(33L, histogram))

    assert(json.get("recordsProcessTime").asLong === 33L)
    assert(json.get("recordProcessTimeSamples").asLong === 100L)
    val percentiles = json.get("recordProcessTimeNanosPercentiles")
    Seq("p50" -> 50000.0, "p90" -> 90000.0, "p99" -> 99000.0).foreach { case (name, expected) =>
      assert(math.abs(percentiles.get(name).asLong - expected) / expected < 0.04, name)
    }
    assert(!percentiles.has("max"))
    assert(!json.has("recordProcessTimeHistogram"))
    assert(!json.has("recordProcessTimeSummary0"))
  }

  test("record time percentiles are omitted when no records were sampled") {
    val json = mapper.valueToTree[JsonNode](taskShuffleReadMetrics(0L, Map.empty))
    assert(!json.has("recordProcessTimeNanosPercentiles"))
    assert(json.get("recordProcessTimeSamples").asLong === 0L)
  }

  test("source metrics report when the task first and last read a block from each source") {
    val json = mapper.valueToTree[JsonNode](taskShuffleReadMetrics(0L, Map.empty,
      blocksFetchedSource = Map(7L -> 2L, 8L -> 1L),
      firstBlockReadTimeSource = Map(7L -> 1000L),
      lastBlockReadTimeSource = Map(7L -> 2500L)))

    val source7 = json.get("sourceMetrics").get("7")
    assert(source7.get("firstBlockReadTime").asLong === 1000L)
    assert(source7.get("lastBlockReadTime").asLong === 2500L)
    val source8 = json.get("sourceMetrics").get("8")
    assert(!source8.has("firstBlockReadTime"))
    assert(!source8.has("lastBlockReadTime"))
    assert(!json.has("firstBlockReadTimeSource"))
  }
}
