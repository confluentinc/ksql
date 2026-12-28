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

import static java.util.Objects.requireNonNull;

import io.confluent.ksql.util.QueryMask;

/**
 * The masked form of a statement's text, computed on first use.
 *
 * <p>Masking re-parses the statement, and the result is only read for logging and error
 * messages, so it is not computed until needed. The masked text is a pure function of the
 * statement text, so this is <i>logically</i> immutable: every caller observes the same value.
 * The cache is a single volatile reference to an immutable {@code String}; if two threads race
 * on first use both compute the same value, which is harmless.
 */
final class LazyMaskedText {

  private final String statementText;
  private volatile String masked;

  static LazyMaskedText of(final String statementText) {
    return new LazyMaskedText(statementText);
  }

  private LazyMaskedText(final String statementText) {
    this.statementText = requireNonNull(statementText, "statementText");
  }

  String get() {
    String result = masked;
    if (result == null) {
      result = QueryMask.getMaskedStatement(statementText);
      masked = result;
    }
    return result;
  }
}
