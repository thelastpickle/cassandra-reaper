/*
 * Copyright 2014-2017 Spotify AB
 * Copyright 2016-2018 The Last Pickle Ltd
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.cassandrareaper.storage;

import io.cassandrareaper.storage.cassandra.CassandraStorageFacade;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import com.codahale.metrics.MetricRegistry;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import io.dropwizard.cassandra.BasicCassandraFactory;
import io.dropwizard.cassandra.options.CassandraOption;
import io.dropwizard.cassandra.options.DurationCassandraOption;
import io.dropwizard.cassandra.schema.SchemaOptionsFactory;
import org.assertj.core.api.Assertions;
import org.cognitor.cassandra.migration.MigrationRepository;
import org.junit.Test;

public final class CassandraStorageFacadeTest {

  private static final class TestCassandraFactory extends BasicCassandraFactory {
    public DriverConfigLoader buildConfig(MetricRegistry metricRegistry) {
      return getConfig(metricRegistry);
    }
  }

  @Test
  public void testMigrationRepository() {
    MigrationRepository migration = new MigrationRepository("db/cassandra");
    Assertions.assertThat(migration.getLatestVersion()).isGreaterThan(0);
  }

  @Test
  public void testOverrideSchemaOptionsWithDefaultValues() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(10);
    schemaOptions.setAgreementIntervalMilliseconds(2000);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverConfigLoader configLoader = factory.buildConfig(new MetricRegistry());
    DriverExecutionProfile profile = configLoader.getInitialConfig().getDefaultProfile();

    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(10));
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(Duration.ofMillis(2000));
  }

  @Test
  public void testOverrideSchemaOptionsWithPackagedValues() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(60);
    schemaOptions.setAgreementIntervalMilliseconds(2000);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverConfigLoader configLoader = factory.buildConfig(new MetricRegistry());
    DriverExecutionProfile profile = configLoader.getInitialConfig().getDefaultProfile();

    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(60));
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(Duration.ofMillis(2000));
  }

  @Test
  public void testOverrideSchemaOptionsNullSchemaOptions() {
    TestCassandraFactory factory = new TestCassandraFactory();
    factory.setSchemaOptions(null);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    Assertions.assertThat(factory.getCassandraOptions()).isNull();
  }

  @Test
  public void testOverrideSchemaOptionsDoesNotOverwriteExistingExplicitOption() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(10);
    schemaOptions.setAgreementIntervalMilliseconds(2000);
    factory.setSchemaOptions(schemaOptions);

    List<CassandraOption> existingOptions = new ArrayList<>();
    DurationCassandraOption customTimeout = new DurationCassandraOption();
    customTimeout.setName(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT.getPath());
    customTimeout.setValue(Duration.ofSeconds(45));
    existingOptions.add(customTimeout);
    factory.setCassandraOptions(existingOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverConfigLoader configLoader = factory.buildConfig(new MetricRegistry());
    DriverExecutionProfile profile = configLoader.getInitialConfig().getDefaultProfile();

    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(45));
  }
}
