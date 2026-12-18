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

  private static DriverExecutionProfile buildProfile(TestCassandraFactory factory) {
    DriverConfigLoader configLoader = factory.buildConfig(new MetricRegistry());
    return configLoader.getInitialConfig().getDefaultProfile();
  }

  private static void assertEffectiveDurations(int timeoutSeconds, int intervalMillis) {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(timeoutSeconds);
    schemaOptions.setAgreementIntervalMilliseconds(intervalMillis);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverExecutionProfile profile = buildProfile(factory);
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(timeoutSeconds));
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(Duration.ofMillis(intervalMillis));
  }

  @Test
  public void testOverrideSchemaOptionsAppliesSecondsAndMilliseconds() {
    // 10s / 2000ms: Docker defaults. 60s / 2000ms: packaged yaml values.
    assertEffectiveDurations(10, 2000);
    assertEffectiveDurations(60, 2000);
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

  @Test
  public void testOverrideSchemaOptionsDoesNotOverwriteExistingExplicitInterval() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(10);
    schemaOptions.setAgreementIntervalMilliseconds(2000);
    factory.setSchemaOptions(schemaOptions);

    List<CassandraOption> existingOptions = new ArrayList<>();
    DurationCassandraOption customInterval = new DurationCassandraOption();
    customInterval.setName(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL.getPath());
    customInterval.setValue(Duration.ofMillis(500));
    existingOptions.add(customInterval);
    factory.setCassandraOptions(existingOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverExecutionProfile profile = buildProfile(factory);
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(Duration.ofMillis(500));
    // The timeout was not explicitly set, so it must still be converted from seconds.
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(10));
  }

  @Test
  public void testOverrideSchemaOptionsOnlyTimeoutSet() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(30);
    schemaOptions.setAgreementIntervalMilliseconds(null);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    Assertions.assertThat(factory.getCassandraOptions()).hasSize(1);
    DriverExecutionProfile profile = buildProfile(factory);
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(Duration.ofSeconds(30));
  }

  @Test
  public void testOverrideSchemaOptionsOnlyIntervalSet() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(null);
    schemaOptions.setAgreementIntervalMilliseconds(1500);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    Assertions.assertThat(factory.getCassandraOptions()).hasSize(1);
    DriverExecutionProfile profile = buildProfile(factory);
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(Duration.ofMillis(1500));
  }

  @Test
  public void testOverrideSchemaOptionsWithLibraryDefaults() {
    // A bare `schemaOptions:` key in the yaml yields a SchemaOptionsFactory with its defaults.
    TestCassandraFactory factory = new TestCassandraFactory();
    factory.setSchemaOptions(new SchemaOptionsFactory());

    CassandraStorageFacade.overrideSchemaOptions(factory);

    DriverExecutionProfile profile = buildProfile(factory);
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT))
        .isEqualTo(
            Duration.ofSeconds(SchemaOptionsFactory.DEFAULT_SCHEMA_AGREEMENT_TIMEOUT_SECONDS));
    Assertions.assertThat(
            profile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_INTERVAL))
        .isEqualTo(
            Duration.ofMillis(SchemaOptionsFactory.DEFAULT_SCHEMA_AGREEMENT_INTERVAL_MILLISECONDS));
  }

  @Test
  public void testOverrideSchemaOptionsNothingToAddLeavesOptionsUntouched() {
    TestCassandraFactory factory = new TestCassandraFactory();
    SchemaOptionsFactory schemaOptions = new SchemaOptionsFactory();
    schemaOptions.setAgreementTimeoutSeconds(null);
    schemaOptions.setAgreementIntervalMilliseconds(null);
    factory.setSchemaOptions(schemaOptions);

    CassandraStorageFacade.overrideSchemaOptions(factory);

    // cassandraOptions was null before the call and must stay null (not become an empty list).
    Assertions.assertThat(factory.getCassandraOptions()).isNull();
  }
}
