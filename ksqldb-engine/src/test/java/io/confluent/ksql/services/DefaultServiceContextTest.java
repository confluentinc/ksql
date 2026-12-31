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

package io.confluent.ksql.services;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.streams.KafkaClientSupplier;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class DefaultServiceContextTest {

  @Mock
  private KafkaClientSupplier kafkaClientSupplier;
  @Mock
  private Admin admin1;
  @Mock
  private Admin admin2;
  @Mock
  private ListTopicsResult listTopicsResult;
  @Mock
  private Supplier<SchemaRegistryClient> srClientSupplier;
  @Mock
  private Supplier<ConnectClient> connectClientSupplier;
  @Mock
  private Supplier<SimpleKsqlClient> ksqlClientSupplier;

  @Before
  public void setUp() {
    when(listTopicsResult.names())
        .thenReturn(KafkaFuture.completedFuture(Collections.emptySet()));
  }

  private DefaultServiceContext serviceContext(
      final Supplier<Admin> adminSupplier,
      final Supplier<Admin> topicAdminSupplier
  ) {
    return new DefaultServiceContext(
        kafkaClientSupplier,
        adminSupplier,
        topicAdminSupplier,
        srClientSupplier,
        connectClientSupplier,
        ksqlClientSupplier
    );
  }

  @Test
  public void shouldCreateSingleAdminWhenSameSupplierUsedForAdminAndTopicAdmin() {
    // Given:
    final AtomicInteger created = new AtomicInteger();
    when(admin1.listTopics()).thenReturn(listTopicsResult);
    final Supplier<Admin> supplier = () -> {
      created.incrementAndGet();
      return admin1;
    };
    final DefaultServiceContext context = serviceContext(supplier, supplier);

    // When:
    final Admin admin = context.getAdminClient();
    context.getTopicClient().listTopicNames();

    // Then:
    assertThat(created.get(), is(1));
    assertThat(admin, sameInstance(admin1));
    verify(admin1).listTopics();
  }

  @Test
  public void shouldCloseSharedAdminOnlyOnce() {
    // Given:
    when(admin1.listTopics()).thenReturn(listTopicsResult);
    final Supplier<Admin> supplier = () -> admin1;
    final DefaultServiceContext context = serviceContext(supplier, supplier);
    context.getAdminClient();
    context.getTopicClient().listTopicNames();

    // When:
    context.close();

    // Then:
    verify(admin1, times(1)).close();
  }

  @Test
  public void shouldCreateSeparateAdminsWhenDifferentSuppliersUsed() {
    // Given:
    when(admin2.listTopics()).thenReturn(listTopicsResult);
    final DefaultServiceContext context = serviceContext(() -> admin1, () -> admin2);

    // When:
    final Admin admin = context.getAdminClient();
    context.getTopicClient().listTopicNames();

    // Then: topic client uses the topic admin, not the general one
    assertThat(admin, sameInstance(admin1));
    verify(admin2).listTopics();
    verify(admin1, never()).listTopics();
  }

  @Test
  public void shouldCloseBothAdminsWhenDifferentSuppliersUsed() {
    // Given:
    when(admin2.listTopics()).thenReturn(listTopicsResult);
    final DefaultServiceContext context = serviceContext(() -> admin1, () -> admin2);
    context.getAdminClient();
    context.getTopicClient().listTopicNames();

    // When:
    context.close();

    // Then:
    verify(admin1, times(1)).close();
    verify(admin2, times(1)).close();
  }

  @Test
  public void shouldNotCreateOrCloseAdminIfNeverUsed() {
    // Given:
    final AtomicInteger created = new AtomicInteger();
    final Supplier<Admin> supplier = () -> {
      created.incrementAndGet();
      return admin1;
    };
    final DefaultServiceContext context = serviceContext(supplier, supplier);

    // When:
    context.close();

    // Then:
    assertThat(created.get(), is(0));
    verify(admin1, never()).close();
  }
}
