/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.connect.transforms;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

public class TestCopyValue {

  @Test
  public void testCopyValueNull() {
    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      SinkRecord record = new SinkRecord("topic", 0, null, null, null, null, 0);
      SinkRecord result = smt.apply(record);
      assertThat(result.value()).isNull();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCopyValueSchemaless() {
    Map<String, String> props = Maps.newHashMap();
    props.put("source.field", "data");
    props.put("target.field", "data_copy");

    Map<String, Object> value = Maps.newHashMap();
    value.put("id", 123L);
    value.put("data", "foobar");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      smt.configure(props);
      SinkRecord record = new SinkRecord("topic", 0, null, null, null, value, 0);
      SinkRecord result = smt.apply(record);
      Map<String, Object> newValue = (Map<String, Object>) result.value();
      assertThat(newValue).hasSize(3);
      assertThat(newValue.get("data_copy")).isEqualTo("foobar");
    }
  }

  @Test
  public void testCopyValueWithSchema() {
    Map<String, String> props =
        ImmutableMap.of(
            "source.field", "data",
            "target.field", "data_copy");

    Schema schema =
        SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).field("data", Schema.STRING_SCHEMA);

    Struct value = new Struct(schema).put("id", 123L).put("data", "foobar");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      smt.configure(props);
      SinkRecord record = new SinkRecord("topic", 0, null, null, schema, value, 0);
      SinkRecord result = smt.apply(record);

      Schema newSchema = result.valueSchema();
      assertThat(newSchema.fields()).hasSize(3);
      assertThat(newSchema.field("data_copy").schema()).isEqualTo(Schema.STRING_SCHEMA);

      Struct newValue = (Struct) result.value();
      assertThat(newValue.get("data_copy")).isEqualTo("foobar");
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCopyMultipleFieldsSchemaless() {
    Map<String, String> props = Maps.newHashMap();
    props.put("source.fields", "id,updated_at");
    props.put("target.fields", "id_copy,updated_at_copy");

    Map<String, Object> value = Maps.newHashMap();
    value.put("id", 123L);
    value.put("updated_at", "2026-06-15T12:00:00Z");
    value.put("name", "test");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      smt.configure(props);
      SinkRecord record = new SinkRecord("topic", 0, null, null, null, value, 0);
      SinkRecord result = smt.apply(record);
      Map<String, Object> newValue = (Map<String, Object>) result.value();
      assertThat(newValue).hasSize(5);
      assertThat(newValue.get("id_copy")).isEqualTo(123L);
      assertThat(newValue.get("updated_at_copy")).isEqualTo("2026-06-15T12:00:00Z");
    }
  }

  @Test
  public void testCopyMultipleFieldsWithSchema() {
    Map<String, String> props =
        ImmutableMap.of(
            "source.fields", "id,updated_at",
            "target.fields", "id_copy,updated_at_copy");

    Schema schema =
        SchemaBuilder.struct()
            .field("id", Schema.INT64_SCHEMA)
            .field("updated_at", Schema.STRING_SCHEMA)
            .field("name", Schema.STRING_SCHEMA);

    Struct value =
        new Struct(schema).put("id", 123L).put("updated_at", "2026-06-15T12:00:00Z").put("name", "test");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      smt.configure(props);
      SinkRecord record = new SinkRecord("topic", 0, null, null, schema, value, 0);
      SinkRecord result = smt.apply(record);

      Schema newSchema = result.valueSchema();
      assertThat(newSchema.fields()).hasSize(5);
      assertThat(newSchema.field("id_copy").schema()).isEqualTo(Schema.INT64_SCHEMA);
      assertThat(newSchema.field("updated_at_copy").schema()).isEqualTo(Schema.STRING_SCHEMA);

      Struct newValue = (Struct) result.value();
      assertThat(newValue.get("id_copy")).isEqualTo(123L);
      assertThat(newValue.get("updated_at_copy")).isEqualTo("2026-06-15T12:00:00Z");
    }
  }

  @Test
  public void testCopyMultipleFieldsMismatchedCountsThrows() {
    Map<String, String> props = Maps.newHashMap();
    props.put("source.fields", "id,updated_at,name");
    props.put("target.fields", "id_copy,updated_at_copy");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      assertThatThrownBy(() -> smt.configure(props))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Number of source fields (3) must match number of target fields (2)");
    }
  }

  @Test
  public void testCopyCannotMixOldAndNewConfig() {
    Map<String, String> props = Maps.newHashMap();
    props.put("source.field", "id");
    props.put("target.fields", "id_copy");

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      assertThatThrownBy(() -> smt.configure(props))
          .isInstanceOf(ConfigException.class)
          .hasMessageContaining("Cannot use");
    }
  }

  @Test
  public void testCopyNoConfigThrows() {
    Map<String, String> props = Maps.newHashMap();

    try (CopyValue<SinkRecord> smt = new CopyValue<>()) {
      assertThatThrownBy(() -> smt.configure(props)).isInstanceOf(ConfigException.class);
    }
  }
}
