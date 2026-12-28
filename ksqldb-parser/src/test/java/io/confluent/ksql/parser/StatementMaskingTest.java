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

package io.confluent.ksql.parser;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;

import io.confluent.ksql.metastore.TypeRegistry;
import io.confluent.ksql.parser.KsqlParser.ParsedStatement;
import io.confluent.ksql.parser.KsqlParser.PreparedStatement;
import io.confluent.ksql.parser.tree.Statement;
import io.confluent.ksql.util.QueryMask;
import org.junit.Test;

/**
 * Masking re-parses the statement, so it is computed lazily and shared between the parsed and
 * prepared forms of a statement.
 */
public class StatementMaskingTest {

  private static final String SQL = "CREATE SOURCE CONNECTOR testconnector WITH ("
      + "\"connector.class\" = 'PostgresSource', "
      + "'connection.url' = 'jdbc:postgresql://localhost:5432/my.db', "
      + "\"key\"='username');";

  private final DefaultKsqlParser parser = new DefaultKsqlParser();
  private final TypeRegistry typeRegistry = mock(TypeRegistry.class);

  private ParsedStatement parse() {
    return parser.parse(SQL).get(0);
  }

  @Test
  public void shouldMaskParsedStatementText() {
    // When:
    final ParsedStatement parsed = parse();

    // Then:
    assertThat(parsed.getMaskedStatementText(), is(QueryMask.getMaskedStatement(SQL)));
    assertThat(parsed.getMaskedStatementText(), not(equalTo(parsed.getUnMaskedStatementText())));
    assertThat(parsed.getMaskedStatementText(), not(containsString("username")));
    assertThat(parsed.getUnMaskedStatementText(), containsString("username"));
    assertThat(parsed.toString(), is(parsed.getMaskedStatementText()));
  }

  @Test
  public void shouldMemoizeParsedStatementMask() {
    // Given:
    final ParsedStatement parsed = parse();

    // Then: computed once, so the same instance is returned
    assertThat(parsed.getMaskedStatementText(), sameInstance(parsed.getMaskedStatementText()));
  }

  @Test
  public void shouldMaskPreparedStatementText() {
    // Given:
    final Statement ast = parser.prepare(parse(), typeRegistry).getStatement();

    // When:
    final PreparedStatement<Statement> prepared = PreparedStatement.of(SQL, ast);

    // Then:
    assertThat(prepared.getMaskedStatementText(), is(QueryMask.getMaskedStatement(SQL)));
    assertThat(prepared.getMaskedStatementText(), not(containsString("username")));
    assertThat(prepared.toString(), is(prepared.getMaskedStatementText()));
  }

  @Test
  public void shouldMemoizePreparedStatementMask() {
    // Given:
    final Statement ast = parser.prepare(parse(), typeRegistry).getStatement();
    final PreparedStatement<Statement> prepared = PreparedStatement.of(SQL, ast);

    // Then:
    assertThat(prepared.getMaskedStatementText(), sameInstance(prepared.getMaskedStatementText()));
  }

  @Test
  public void shouldShareMaskBetweenParsedAndPreparedStatement() {
    // Given:
    final ParsedStatement parsed = parse();

    // When:
    final PreparedStatement<?> prepared = parser.prepare(parsed, typeRegistry);

    // Then:
    assertThat(prepared.getUnMaskedStatementText(), is(parsed.getUnMaskedStatementText()));
    assertThat(prepared.getMaskedStatementText(), sameInstance(parsed.getMaskedStatementText()));
  }

  @Test
  public void shouldShareMaskWhenDerivingPreparedStatementWithSameText() {
    // Given:
    final PreparedStatement<?> original = parser.prepare(parse(), typeRegistry);

    // When:
    final PreparedStatement<Statement> derived =
        PreparedStatement.withMaskOf(original, original.getStatement());

    // Then:
    assertThat(derived.getUnMaskedStatementText(), is(original.getUnMaskedStatementText()));
    assertThat(derived.getMaskedStatementText(), sameInstance(original.getMaskedStatementText()));
    assertThat(derived, is(original));
  }

  @Test
  public void shouldNotIncludeMaskInEquality() {
    // Given:
    final Statement ast = parser.prepare(parse(), typeRegistry).getStatement();

    // When:
    final PreparedStatement<Statement> first = PreparedStatement.of(SQL, ast);
    final PreparedStatement<Statement> second = PreparedStatement.of(SQL, ast);
    first.getMaskedStatementText();

    // Then: equal regardless of whether the mask has been computed
    assertThat(first, is(second));
    assertThat(first.hashCode(), is(second.hashCode()));
  }
}
