/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.ksql.schema.ksql;

import static io.confluent.ksql.schema.ksql.SystemColumns.CURRENT_PSEUDOCOLUMN_VERSION_NUMBER;
import static io.confluent.ksql.schema.ksql.SystemColumns.LEGACY_PSEUDOCOLUMN_VERSION_NUMBER;
import static io.confluent.ksql.schema.ksql.SystemColumns.ROWOFFSET_NAME;
import static io.confluent.ksql.schema.ksql.SystemColumns.ROWPARTITION_NAME;
import static io.confluent.ksql.schema.ksql.SystemColumns.ROWTIME_NAME;
import static io.confluent.ksql.schema.ksql.SystemColumns.WINDOWEND_NAME;
import static io.confluent.ksql.schema.ksql.SystemColumns.WINDOWSTART_NAME;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThrows;

import io.confluent.ksql.name.ColumnName;
import org.junit.Test;

public class SystemColumnsTest {

  @Test
  public void shouldReturnLegacyPseudoColumnNames() {
    assertThat(SystemColumns.pseudoColumnNames(LEGACY_PSEUDOCOLUMN_VERSION_NUMBER),
        containsInAnyOrder(ROWTIME_NAME));
  }

  @Test
  public void shouldReturnCurrentPseudoColumnNames() {
    assertThat(SystemColumns.pseudoColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER),
        containsInAnyOrder(ROWTIME_NAME, ROWPARTITION_NAME, ROWOFFSET_NAME));
    assertThat(SystemColumns.pseudoColumnNames(),
        is(SystemColumns.pseudoColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER)));
  }

  @Test
  public void shouldReturnSamePseudoColumnNamesInstanceOnRepeatedCalls() {
    // Called per record, so must not be rebuilt per call.
    assertThat(SystemColumns.pseudoColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER)
        == SystemColumns.pseudoColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER), is(true));
  }

  @Test
  public void shouldReturnImmutablePseudoColumnNames() {
    assertThrows(UnsupportedOperationException.class,
        () -> SystemColumns.pseudoColumnNames().add(ColumnName.of("FOO")));
    assertThrows(UnsupportedOperationException.class,
        () -> SystemColumns.pseudoColumnNames().clear());
  }

  @Test
  public void shouldReturnSystemColumnNamesIncludingWindowBounds() {
    assertThat(SystemColumns.systemColumnNames(LEGACY_PSEUDOCOLUMN_VERSION_NUMBER),
        containsInAnyOrder(ROWTIME_NAME, WINDOWSTART_NAME, WINDOWEND_NAME));
    assertThat(SystemColumns.systemColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER),
        containsInAnyOrder(ROWTIME_NAME, ROWPARTITION_NAME, ROWOFFSET_NAME,
            WINDOWSTART_NAME, WINDOWEND_NAME));
    assertThat(SystemColumns.systemColumnNames(),
        is(SystemColumns.systemColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER)));
  }

  @Test
  public void shouldReturnImmutableSystemColumnNames() {
    assertThrows(UnsupportedOperationException.class,
        () -> SystemColumns.systemColumnNames().add(ColumnName.of("FOO")));
  }

  @Test
  public void shouldIdentifySystemColumnsPerVersion() {
    assertThat(SystemColumns.isSystemColumn(ROWPARTITION_NAME, LEGACY_PSEUDOCOLUMN_VERSION_NUMBER),
        is(false));
    assertThat(SystemColumns.isSystemColumn(ROWPARTITION_NAME,
        CURRENT_PSEUDOCOLUMN_VERSION_NUMBER), is(true));
    assertThat(SystemColumns.isSystemColumn(ROWTIME_NAME), is(true));
    assertThat(SystemColumns.isSystemColumn(WINDOWSTART_NAME), is(true));
    assertThat(SystemColumns.isSystemColumn(ColumnName.of("FOO")), is(false));
  }

  @Test
  public void shouldIdentifyPseudoColumns() {
    assertThat(SystemColumns.isPseudoColumn(ROWTIME_NAME), is(true));
    assertThat(SystemColumns.isPseudoColumn(ROWOFFSET_NAME), is(true));
    assertThat(SystemColumns.isPseudoColumn(WINDOWSTART_NAME), is(false));
    assertThat(SystemColumns.isPseudoColumn(ColumnName.of("FOO")), is(false));
  }

  @Test
  public void shouldThrowOnInvalidPseudoColumnVersion() {
    assertThrows(IllegalArgumentException.class,
        () -> SystemColumns.pseudoColumnNames(LEGACY_PSEUDOCOLUMN_VERSION_NUMBER - 1));
    assertThrows(IllegalArgumentException.class,
        () -> SystemColumns.pseudoColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER + 1));
    assertThrows(IllegalArgumentException.class,
        () -> SystemColumns.systemColumnNames(CURRENT_PSEUDOCOLUMN_VERSION_NUMBER + 1));
  }
}
