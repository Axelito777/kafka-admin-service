package cl.duoc.pedidos360.kafka_admin_service.service;

import cl.duoc.pedidos360.kafka_admin_service.config.KafkaAdminProperties;
import cl.duoc.pedidos360.kafka_admin_service.config.KafkaTopics;
import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.ConsumerGroupSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.CreateTopicRequest;
import cl.duoc.pedidos360.kafka_admin_service.dto.PartitionInfoResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.PartitionLagResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicDetailResponse;
import cl.duoc.pedidos360.kafka_admin_service.dto.TopicSummaryResponse;
import cl.duoc.pedidos360.kafka_admin_service.exception.BadRequestException;
import cl.duoc.pedidos360.kafka_admin_service.exception.ConflictException;
import cl.duoc.pedidos360.kafka_admin_service.exception.KafkaUnavailableException;
import cl.duoc.pedidos360.kafka_admin_service.exception.ResourceNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Service;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Lógica de administración de Kafka usando AdminClient.
 * Todas las operaciones de AdminClient son asíncronas (KafkaFuture); aquí esperamos
 * el resultado con un timeout corto y traducimos los errores de Kafka a excepciones propias.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaAdminService {

    private final AdminClient adminClient;
    private final KafkaAdminProperties props;

    // ============================== TÓPICOS ==============================

    /** Lista los tópicos (sin los internos de Kafka) con su cantidad de particiones y réplicas */
    public List<TopicSummaryResponse> listarTopicos() {
        var nombres = esperar(adminClient.listTopics().names(), "tópicos");
        if (nombres.isEmpty()) {
            return List.of();
        }
        Map<String, TopicDescription> descripciones =
                esperar(adminClient.describeTopics(nombres).allTopicNames(), "tópicos");
        return descripciones.values().stream()
                .map(this::aResumen)
                .sorted(Comparator.comparing(TopicSummaryResponse::name))
                .toList();
    }

    /** Crea un tópico. 409 si ya existe. */
    public TopicSummaryResponse crearTopico(CreateTopicRequest request) {
        NewTopic nuevo = new NewTopic(request.getName(), request.getPartitions(),
                request.getReplicationFactor().shortValue());
        esperar(adminClient.createTopics(List.of(nuevo)).all(), "tópico '" + request.getName() + "'");
        log.info("Tópico creado: {} (particiones={}, rf={})", request.getName(),
                request.getPartitions(), request.getReplicationFactor());
        return new TopicSummaryResponse(request.getName(), request.getPartitions(),
                request.getReplicationFactor(), esProtegido(request.getName()));
    }

    /** Describe particiones (líder, réplicas, ISR) y configs no-default del tópico */
    public TopicDetailResponse describirTopico(String nombre) {
        String recurso = "tópico '" + nombre + "'";
        TopicDescription descripcion = obtenerDescripcion(nombre);

        ConfigResource cr = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Map<ConfigResource, Config> configs = esperar(adminClient.describeConfigs(List.of(cr)).all(), recurso);

        // TreeMap para que las configs salgan ordenadas alfabéticamente
        Map<String, String> configsNoDefault = new TreeMap<>();
        Config config = configs.get(cr);
        if (config != null) {
            for (ConfigEntry entry : config.entries()) {
                if (!entry.isDefault() && !entry.isSensitive()) {
                    configsNoDefault.put(entry.name(), entry.value());
                }
            }
        }

        List<PartitionInfoResponse> particiones = descripcion.partitions().stream()
                .map(this::aParticion)
                .toList();

        return new TopicDetailResponse(nombre, esProtegido(nombre),
                factorReplicacion(descripcion), particiones, configsNoDefault);
    }

    /** Elimina un tópico. Los tópicos oficiales de Pedidos360 están protegidos (409). */
    public void eliminarTopico(String nombre) {
        if (esProtegido(nombre)) {
            throw new ConflictException("El tópico '" + nombre + "' es parte de Pedidos360 y no se puede eliminar. "
                    + "Tópicos protegidos: " + KafkaTopics.PROTEGIDOS);
        }
        esperar(adminClient.deleteTopics(List.of(nombre)).all(), "tópico '" + nombre + "'");
        log.info("Tópico eliminado: {}", nombre);
    }

    /** Cambia configs del tópico (ej. retention.ms) y devuelve el detalle actualizado */
    public TopicDetailResponse actualizarConfig(String nombre, Map<String, String> nuevasConfigs) {
        ConfigResource cr = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        // incrementalAlterConfigs: solo cambia las claves enviadas, el resto queda igual
        List<AlterConfigOp> operaciones = nuevasConfigs.entrySet().stream()
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
        esperar(adminClient.incrementalAlterConfigs(Map.of(cr, operaciones)).all(), "tópico '" + nombre + "'");
        log.info("Configs del tópico {} actualizadas: {}", nombre, nuevasConfigs);
        return describirTopico(nombre);
    }

    /** Aumenta las particiones a totalPartitions. Kafka no permite reducirlas (409). */
    public TopicDetailResponse aumentarParticiones(String nombre, int totalParticiones) {
        int actuales = obtenerDescripcion(nombre).partitions().size();
        if (totalParticiones <= actuales) {
            throw new ConflictException("El tópico '" + nombre + "' ya tiene " + actuales
                    + " particiones. Kafka solo permite aumentarlas: totalPartitions debe ser mayor que " + actuales);
        }
        esperar(adminClient.createPartitions(Map.of(nombre, NewPartitions.increaseTo(totalParticiones))).all(),
                "tópico '" + nombre + "'");
        log.info("Particiones del tópico {}: {} -> {}", nombre, actuales, totalParticiones);
        return describirTopico(nombre);
    }

    // ========================= GRUPOS DE CONSUMIDORES =========================

    /** Lista los grupos de consumidores con su estado */
    public List<ConsumerGroupSummaryResponse> listarGrupos() {
        var grupos = esperar(adminClient.listGroups(ListGroupsOptions.forConsumerGroups()).all(), "grupos");
        return grupos.stream()
                .map(g -> new ConsumerGroupSummaryResponse(g.groupId(), estado(g)))
                .sorted(Comparator.comparing(ConsumerGroupSummaryResponse::groupId))
                .toList();
    }

    /** Detalle del grupo: por partición, offset confirmado, último offset y lag */
    public ConsumerGroupDetailResponse describirGrupo(String groupId) {
        String recurso = "grupo '" + groupId + "'";
        ConsumerGroupDescription descripcion = esperar(
                adminClient.describeConsumerGroups(List.of(groupId)).all(), recurso).get(groupId);

        // Según la versión del broker, un grupo inexistente llega como excepción o con estado DEAD
        if (descripcion == null || descripcion.groupState() == GroupState.DEAD) {
            throw new ResourceNotFoundException("No existe el grupo de consumidores '" + groupId + "'");
        }

        // 1) Offsets confirmados por el grupo (puede haber particiones con valor null)
        Map<TopicPartition, OffsetAndMetadata> confirmados = esperar(
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(), recurso)
                .entrySet().stream()
                .filter(e -> e.getValue() != null)
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        List<PartitionLagResponse> particiones = List.of();
        if (!confirmados.isEmpty()) {
            // 2) Último offset de cada partición (latest)
            Map<TopicPartition, OffsetSpec> pedido = confirmados.keySet().stream()
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResultInfo> finales =
                    esperar(adminClient.listOffsets(pedido).all(), recurso);

            // 3) lag = último - confirmado (nunca negativo)
            particiones = confirmados.entrySet().stream()
                    .map(e -> {
                        TopicPartition tp = e.getKey();
                        long actual = e.getValue().offset();
                        ListOffsetsResultInfo info = finales.get(tp);
                        long fin = info != null ? info.offset() : actual;
                        return new PartitionLagResponse(tp.topic(), tp.partition(), actual, fin,
                                Math.max(0, fin - actual));
                    })
                    .sorted(Comparator.comparing(PartitionLagResponse::topic)
                            .thenComparingInt(PartitionLagResponse::partition))
                    .toList();
        }

        long lagTotal = particiones.stream().mapToLong(PartitionLagResponse::lag).sum();
        return new ConsumerGroupDetailResponse(groupId, descripcion.groupState().toString(),
                descripcion.members().size(), lagTotal, particiones);
    }

    // ============================== AUXILIARES ==============================

    private TopicDescription obtenerDescripcion(String nombre) {
        Map<String, TopicDescription> mapa = esperar(
                adminClient.describeTopics(List.of(nombre)).allTopicNames(), "tópico '" + nombre + "'");
        TopicDescription descripcion = mapa.get(nombre);
        if (descripcion == null) {
            throw new ResourceNotFoundException("No existe el tópico '" + nombre + "'");
        }
        return descripcion;
    }

    private boolean esProtegido(String nombre) {
        return KafkaTopics.PROTEGIDOS.contains(nombre);
    }

    private TopicSummaryResponse aResumen(TopicDescription d) {
        return new TopicSummaryResponse(d.name(), d.partitions().size(), factorReplicacion(d), esProtegido(d.name()));
    }

    private int factorReplicacion(TopicDescription d) {
        return d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
    }

    private PartitionInfoResponse aParticion(TopicPartitionInfo p) {
        Integer lider = (p.leader() == null || p.leader().isEmpty()) ? null : p.leader().id();
        return new PartitionInfoResponse(p.partition(), lider, idsDe(p.replicas()), idsDe(p.isr()));
    }

    private List<Integer> idsDe(List<Node> nodos) {
        return nodos.stream().map(Node::id).toList();
    }

    private String estado(GroupListing g) {
        return g.groupState().map(GroupState::toString).orElse(GroupState.UNKNOWN.toString());
    }

    /**
     * Espera el resultado de una operación de AdminClient con el timeout configurado
     * y convierte los errores de Kafka en excepciones HTTP del servicio.
     */
    private <T> T esperar(KafkaFuture<T> future, String recurso) {
        try {
            return future.get(props.getTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new KafkaUnavailableException("Kafka no respondió en " + props.getTimeoutMs() + " ms");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaUnavailableException("Operación interrumpida mientras se esperaba a Kafka");
        } catch (ExecutionException e) {
            throw traducir(e.getCause(), recurso);
        }
    }

    private RuntimeException traducir(Throwable causa, String recurso) {
        if (causa instanceof UnknownTopicOrPartitionException) {
            return new ResourceNotFoundException("No existe el " + recurso);
        }
        if (causa instanceof GroupIdNotFoundException) {
            return new ResourceNotFoundException("No existe el " + recurso);
        }
        if (causa instanceof TopicExistsException) {
            return new ConflictException("Ya existe el " + recurso);
        }
        if (causa instanceof InvalidPartitionsException) {
            return new ConflictException("Cambio de particiones no permitido: " + causa.getMessage());
        }
        if (causa instanceof InvalidReplicationFactorException
                || causa instanceof InvalidConfigurationException
                || causa instanceof InvalidTopicException
                || causa instanceof InvalidRequestException) {
            return new BadRequestException("Kafka rechazó la operación: " + causa.getMessage());
        }
        if (causa instanceof org.apache.kafka.common.errors.TimeoutException) {
            return new KafkaUnavailableException("Kafka no respondió en " + props.getTimeoutMs() + " ms");
        }
        log.error("Error no esperado de Kafka sobre {}", recurso, causa);
        return new IllegalStateException("Error de Kafka: " + (causa != null ? causa.getMessage() : "desconocido"), causa);
    }
}
