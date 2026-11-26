package cl.duoc.pedidos360.kafka_admin_service.service;

import cl.duoc.pedidos360.kafka_admin_service.config.KafkaAdminProperties;
import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.CreateTopicRequest;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.exception.BadRequestException;
import cl.duoc.pedidos360.kafka_admin_service.exception.ConflictException;
import cl.duoc.pedidos360.kafka_admin_service.exception.KafkaUnavailableException;
import cl.duoc.pedidos360.kafka_admin_service.exception.ResourceNotFoundException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests del service con AdminClient mockeado: no se necesita un broker real.
 */
@ExtendWith(MockitoExtension.class)
class KafkaAdminServiceTest {

    @Mock
    private AdminClient adminClient;

    private KafkaAdminService service;

    private final Node broker1 = new Node(1, "kafka1", 29092);
    private final Node broker2 = new Node(2, "kafka2", 29092);
    private final Node broker3 = new Node(3, "kafka3", 29092);

    @BeforeEach
    void setUp() {
        KafkaAdminProperties props = new KafkaAdminProperties();
        props.setTimeoutMs(100); // timeout corto para el test de 503
        service = new KafkaAdminService(adminClient, props);
    }

    // ------------------------------ helpers ------------------------------

    /** Future que falla con la excepción de Kafka indicada */
    private static <T> KafkaFuture<T> fallido(Throwable error) {
        KafkaFutureImpl<T> f = new KafkaFutureImpl<>();
        f.completeExceptionally(error);
        return f;
    }

    /** Tópico con N particiones, cada una replicada en los 3 brokers */
    private TopicDescription topico(String nombre, int particiones) {
        List<TopicPartitionInfo> parts = new java.util.ArrayList<>();
        for (int i = 0; i < particiones; i++) {
            parts.add(new TopicPartitionInfo(i, broker1, List.of(broker1, broker2, broker3), List.of(broker1, broker2)));
        }
        return new TopicDescription(nombre, false, parts);
    }

    private void mockDescribeTopics(KafkaFuture<Map<String, TopicDescription>> future) {
        DescribeTopicsResult result = mock(DescribeTopicsResult.class);
        when(result.allTopicNames()).thenReturn(future);
        when(adminClient.describeTopics(anyCollection())).thenReturn(result);
    }

    private void mockDescribeConfigs(String topico, ConfigEntry... entries) {
        DescribeConfigsResult result = mock(DescribeConfigsResult.class);
        ConfigResource cr = new ConfigResource(ConfigResource.Type.TOPIC, topico);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(Map.of(cr, new Config(List.of(entries)))));
        when(adminClient.describeConfigs(anyCollection())).thenReturn(result);
    }

    // ------------------------------ tópicos ------------------------------

    @Test
    void listarTopicos_devuelveResumenOrdenadoYMarcaProtegidos() {
        ListTopicsResult listResult = mock(ListTopicsResult.class);
        when(listResult.names()).thenReturn(KafkaFuture.completedFuture(Set.of("user-events", "demo")));
        when(adminClient.listTopics()).thenReturn(listResult);
        mockDescribeTopics(KafkaFuture.completedFuture(Map.of(
                "user-events", topico("user-events", 3),
                "demo", topico("demo", 1))));

        List<TopicSummaryResponse> topicos = service.listarTopicos();

        assertThat(topicos).extracting(TopicSummaryResponse::name).containsExactly("demo", "user-events");
        assertThat(topicos.get(1).partitions()).isEqualTo(3);
        assertThat(topicos.get(1).replicationFactor()).isEqualTo(3);
        assertThat(topicos.get(1).protegido()).isTrue();
        assertThat(topicos.get(0).protegido()).isFalse();
    }

    @Test
    void crearTopico_ok() {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.createTopics(anyCollection())).thenReturn(result);

        TopicSummaryResponse creado = service.crearTopico(new CreateTopicRequest("demo", 3, 3));

        assertThat(creado.name()).isEqualTo("demo");
        assertThat(creado.partitions()).isEqualTo(3);
    }

    @Test
    void crearTopico_yaExiste_lanza409() {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        when(result.all()).thenReturn(fallido(new TopicExistsException("existe")));
        when(adminClient.createTopics(anyCollection())).thenReturn(result);

        assertThatThrownBy(() -> service.crearTopico(new CreateTopicRequest("demo", 3, 3)))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Ya existe");
    }

    @Test
    void describirTopico_devuelveLiderReplicasIsrYSoloConfigsNoDefault() {
        mockDescribeTopics(KafkaFuture.completedFuture(Map.of("payment-attempts", topico("payment-attempts", 3))));
        ConfigEntry definida = new ConfigEntry("retention.ms", "604800000"); // fuente != default
        ConfigEntry porDefecto = new ConfigEntry("segment.bytes", "1073741824",
                ConfigEntry.ConfigSource.DEFAULT_CONFIG, false, false, List.of(), ConfigEntry.ConfigType.INT, null);
        mockDescribeConfigs("payment-attempts", definida, porDefecto);

        TopicDetailResponse detalle = service.describirTopico("payment-attempts");

        assertThat(detalle.protegido()).isTrue();
        assertThat(detalle.partitions()).hasSize(3);
        assertThat(detalle.partitions().get(0).leader()).isEqualTo(1);
        assertThat(detalle.partitions().get(0).replicas()).containsExactly(1, 2, 3);
        assertThat(detalle.partitions().get(0).isr()).containsExactly(1, 2);
        assertThat(detalle.configs()).containsEntry("retention.ms", "604800000")
                .doesNotContainKey("segment.bytes");
    }

    @Test
    void describirTopico_inexistente_lanza404() {
        mockDescribeTopics(fallido(new UnknownTopicOrPartitionException("no existe")));

        assertThatThrownBy(() -> service.describirTopico("fantasma"))
                .isInstanceOf(ResourceNotFoundException.class)
                .hasMessageContaining("fantasma");
    }

    @Test
    void eliminarTopico_protegido_lanza409YNoLlamaAKafka() {
        assertThatThrownBy(() -> service.eliminarTopico("payment-attempts"))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("no se puede eliminar");
        assertThatThrownBy(() -> service.eliminarTopico("user-events"))
                .isInstanceOf(ConflictException.class);
        assertThatThrownBy(() -> service.eliminarTopico("order-events"))
                .isInstanceOf(ConflictException.class);

        verify(adminClient, never()).deleteTopics(anyCollection());
    }

    @Test
    void eliminarTopico_noProtegido_ok() {
        DeleteTopicsResult result = mock(DeleteTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.deleteTopics(anyCollection())).thenReturn(result);

        service.eliminarTopico("demo");

        verify(adminClient).deleteTopics(List.of("demo"));
    }

    @Test
    void actualizarConfig_valorInvalido_lanza400() {
        var result = mock(org.apache.kafka.clients.admin.AlterConfigsResult.class);
        when(result.all()).thenReturn(fallido(new InvalidConfigurationException("valor inválido")));
        when(adminClient.incrementalAlterConfigs(anyMap())).thenReturn(result);

        assertThatThrownBy(() -> service.actualizarConfig("demo", Map.of("retention.ms", "abc")))
                .isInstanceOf(BadRequestException.class);
    }

    @Test
    void aumentarParticiones_igualOMenor_lanza409YNoLlamaAKafka() {
        mockDescribeTopics(KafkaFuture.completedFuture(Map.of("demo", topico("demo", 3))));

        assertThatThrownBy(() -> service.aumentarParticiones("demo", 2))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("solo permite aumentarlas");
        assertThatThrownBy(() -> service.aumentarParticiones("demo", 3))
                .isInstanceOf(ConflictException.class);

        verify(adminClient, never()).createPartitions(anyMap());
    }

    @Test
    void aumentarParticiones_mayor_llamaACreatePartitions() {
        // 1ª descripción: 3 particiones; 2ª (después del cambio): 6
        DescribeTopicsResult result = mock(DescribeTopicsResult.class);
        when(result.allTopicNames()).thenReturn(
                KafkaFuture.completedFuture(Map.of("demo", topico("demo", 3))),
                KafkaFuture.completedFuture(Map.of("demo", topico("demo", 6))));
        when(adminClient.describeTopics(anyCollection())).thenReturn(result);
        CreatePartitionsResult cpr = mock(CreatePartitionsResult.class);
        when(cpr.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.createPartitions(anyMap())).thenReturn(cpr);
        mockDescribeConfigs("demo");

        TopicDetailResponse detalle = service.aumentarParticiones("demo", 6);

        assertThat(detalle.partitions()).hasSize(6);
        verify(adminClient).createPartitions(anyMap());
    }

    @Test
    void kafkaNoResponde_lanza503() {
        ListTopicsResult listResult = mock(ListTopicsResult.class);
        when(listResult.names()).thenReturn(new KafkaFutureImpl<>()); // nunca se completa
        when(adminClient.listTopics()).thenReturn(listResult);

        assertThatThrownBy(() -> service.listarTopicos())
                .isInstanceOf(KafkaUnavailableException.class)
                .hasMessageContaining("100 ms");
    }

    // ------------------------ grupos de consumidores ------------------------

    @Test
    void listarGrupos_devuelveIdYEstado() {
        ListGroupsResult result = mock(ListGroupsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(List.of(
                new GroupListing("ms-pago-group", Optional.of(GroupType.CONSUMER), "consumer", Optional.of(GroupState.STABLE)),
                new GroupListing("analytics-group", Optional.of(GroupType.CONSUMER), "consumer", Optional.empty()))));
        when(adminClient.listGroups(any())).thenReturn(result);

        List<ConsumerGroupSummaryResponse> grupos = service.listarGrupos();

        assertThat(grupos).extracting(ConsumerGroupSummaryResponse::groupId)
                .containsExactly("analytics-group", "ms-pago-group");
        assertThat(grupos.get(0).state()).isEqualTo("Unknown");
        assertThat(grupos.get(1).state()).isEqualTo("Stable");
    }

    @Test
    void describirGrupo_calculaLagPorParticionYTotal() {
        String grupo = "ms-pago-group";
        ConsumerGroupDescription desc = mock(ConsumerGroupDescription.class);
        when(desc.groupState()).thenReturn(GroupState.STABLE);
        when(desc.members()).thenReturn(List.of());
        DescribeConsumerGroupsResult dcg = mock(DescribeConsumerGroupsResult.class);
        when(dcg.all()).thenReturn(KafkaFuture.completedFuture(Map.of(grupo, desc)));
        when(adminClient.describeConsumerGroups(anyCollection())).thenReturn(dcg);

        TopicPartition p0 = new TopicPartition("payment-attempts", 0);
        TopicPartition p1 = new TopicPartition("payment-attempts", 1);
        TopicPartition p2 = new TopicPartition("payment-attempts", 2);
        Map<TopicPartition, OffsetAndMetadata> confirmados = new HashMap<>();
        confirmados.put(p0, new OffsetAndMetadata(10));
        confirmados.put(p1, new OffsetAndMetadata(5));
        confirmados.put(p2, null); // partición sin offset confirmado: se ignora
        ListConsumerGroupOffsetsResult lcgo = mock(ListConsumerGroupOffsetsResult.class);
        when(lcgo.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(confirmados));
        when(adminClient.listConsumerGroupOffsets(anyString())).thenReturn(lcgo);

        ListOffsetsResult lor = mock(ListOffsetsResult.class);
        when(lor.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
                p0, new ListOffsetsResultInfo(15, -1, Optional.empty()),
                p1, new ListOffsetsResultInfo(5, -1, Optional.empty()))));
        when(adminClient.listOffsets(anyMap())).thenReturn(lor);

        ConsumerGroupDetailResponse detalle = service.describirGrupo(grupo);

        assertThat(detalle.state()).isEqualTo("Stable");
        assertThat(detalle.partitions()).hasSize(2);
        assertThat(detalle.partitions().get(0).lag()).isEqualTo(5);  // 15 - 10
        assertThat(detalle.partitions().get(1).lag()).isZero();      // 5 - 5
        assertThat(detalle.totalLag()).isEqualTo(5);
    }

    @Test
    void describirGrupo_inexistentePorExcepcion_lanza404() {
        DescribeConsumerGroupsResult dcg = mock(DescribeConsumerGroupsResult.class);
        when(dcg.all()).thenReturn(fallido(new GroupIdNotFoundException("no existe")));
        when(adminClient.describeConsumerGroups(anyCollection())).thenReturn(dcg);

        assertThatThrownBy(() -> service.describirGrupo("fantasma"))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void describirGrupo_estadoDead_lanza404() {
        ConsumerGroupDescription desc = mock(ConsumerGroupDescription.class);
        when(desc.groupState()).thenReturn(GroupState.DEAD);
        DescribeConsumerGroupsResult dcg = mock(DescribeConsumerGroupsResult.class);
        when(dcg.all()).thenReturn(KafkaFuture.completedFuture(Map.of("fantasma", desc)));
        when(adminClient.describeConsumerGroups(anyCollection())).thenReturn(dcg);

        assertThatThrownBy(() -> service.describirGrupo("fantasma"))
                .isInstanceOf(ResourceNotFoundException.class);
        verify(adminClient, never()).listConsumerGroupOffsets(anyString());
    }
}
