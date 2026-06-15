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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.cache.Cache;
import org.apache.kafka.common.cache.LRUCache;
import org.apache.kafka.common.cache.SynchronizedCache;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.transforms.util.Requirements;
import org.apache.kafka.connect.transforms.util.SchemaUtil;
import org.apache.kafka.connect.transforms.util.SimpleConfig;

public class CopyValue<R extends ConnectRecord<R>> implements Transformation<R> {

  private static final String SOURCE_FIELD = "source.field";
  private static final String TARGET_FIELD = "target.field";
  private static final String SOURCE_FIELDS = "source.fields";
  private static final String TARGET_FIELDS = "target.fields";

  public static final ConfigDef CONFIG_DEF =
      new ConfigDef()
          .define(
              SOURCE_FIELD,
              ConfigDef.Type.STRING,
              "",
              ConfigDef.Importance.HIGH,
              "Source field name.")
          .define(
              TARGET_FIELD,
              ConfigDef.Type.STRING,
              "",
              ConfigDef.Importance.HIGH,
              "Target field name.")
          .define(
              SOURCE_FIELDS,
              ConfigDef.Type.STRING,
              "",
              ConfigDef.Importance.HIGH,
              "Source field names, comma-separated.")
          .define(
              TARGET_FIELDS,
              ConfigDef.Type.STRING,
              "",
              ConfigDef.Importance.HIGH,
              "Target field names, comma-separated.");

  private List<String> sourceFields;
  private List<String> targetFields;
  private Cache<Schema, Schema> schemaUpdateCache;

  @Override
  public void configure(Map<String, ?> props) {
    SimpleConfig config = new SimpleConfig(CONFIG_DEF, props);
    String sourceFieldsStr = config.getString(SOURCE_FIELDS);
    String targetFieldsStr = config.getString(TARGET_FIELDS);

    if (!sourceFieldsStr.isEmpty() || !targetFieldsStr.isEmpty()) {
      sourceFields = parseFields(sourceFieldsStr);
      targetFields = parseFields(targetFieldsStr);
    } else {
      String sourceField = config.getString(SOURCE_FIELD);
      String targetField = config.getString(TARGET_FIELD);
      if (sourceField.isEmpty() || targetField.isEmpty()) {
        throw new ConfigException(
            "Must set either 'source.fields' and 'target.fields' or 'source.field' and 'target.field'");
      }
      sourceFields = List.of(sourceField);
      targetFields = List.of(targetField);
    }

    if (sourceFields.size() != targetFields.size()) {
      throw new ConfigException(
          String.format(
              "source.fields and target.fields must have the same number of fields, got %d and %d",
              sourceFields.size(), targetFields.size()));
    }

    schemaUpdateCache = new SynchronizedCache<>(new LRUCache<>(16));
  }

  private static List<String> parseFields(String fieldsStr) {
    List<String> fields = new ArrayList<>();
    for (String field : fieldsStr.split(",", -1)) {
      String trimmed = field.trim();
      if (!trimmed.isEmpty()) {
        fields.add(trimmed);
      }
    }
    return fields;
  }

  @Override
  public R apply(R record) {
    if (record.value() == null) {
      return record;
    } else if (record.valueSchema() == null) {
      return applySchemaless(record);
    } else {
      return applyWithSchema(record);
    }
  }

  private R applySchemaless(R record) {
    Map<String, Object> value = Requirements.requireMap(record.value(), "copy value");

    Map<String, Object> updatedValue = Maps.newHashMap(value);
    for (int i = 0; i < sourceFields.size(); i++) {
      updatedValue.put(targetFields.get(i), value.get(sourceFields.get(i)));
    }

    return newRecord(record, null, updatedValue);
  }

  private R applyWithSchema(R record) {
    Struct value = Requirements.requireStruct(record.value(), "copy value");

    Schema updatedSchema = schemaUpdateCache.get(value.schema());
    if (updatedSchema == null) {
      updatedSchema = makeUpdatedSchema(value.schema());
      schemaUpdateCache.put(value.schema(), updatedSchema);
    }

    Struct updatedValue = new Struct(updatedSchema);

    for (Field field : value.schema().fields()) {
      updatedValue.put(field.name(), value.get(field));
    }
    for (int i = 0; i < sourceFields.size(); i++) {
      updatedValue.put(targetFields.get(i), value.get(sourceFields.get(i)));
    }

    return newRecord(record, updatedSchema, updatedValue);
  }

  private Schema makeUpdatedSchema(Schema schema) {
    SchemaBuilder builder = SchemaUtil.copySchemaBasics(schema, SchemaBuilder.struct());

    for (Field field : schema.fields()) {
      builder.field(field.name(), field.schema());
    }
    for (int i = 0; i < sourceFields.size(); i++) {
      builder.field(targetFields.get(i), schema.field(sourceFields.get(i)).schema());
    }

    return builder.build();
  }

  @Override
  public void close() {
    schemaUpdateCache = null;
  }

  @Override
  public ConfigDef config() {
    return CONFIG_DEF;
  }

  protected R newRecord(R record, Schema updatedSchema, Object updatedValue) {
    return record.newRecord(
        record.topic(),
        record.kafkaPartition(),
        record.keySchema(),
        record.key(),
        updatedSchema,
        updatedValue,
        record.timestamp());
  }
}
