package cl.duoc.pedidos360.kafka_admin_service.config;

import java.util.Set;

/**
 * Tópicos oficiales de Pedidos360 (los crea kafka-infra/create-topics.sh).
 * Están protegidos: este servicio no permite borrarlos.
 */
public final class KafkaTopics {

    public static final String PAYMENT_ATTEMPTS = "payment-attempts";
    public static final String USER_EVENTS = "user-events";
    /** Pedidos creados (orders-service -> reportes-service) */
    public static final String ORDER_EVENTS = "order-events";

    /** Tópicos que no se pueden eliminar por API */
    public static final Set<String> PROTEGIDOS = Set.of(PAYMENT_ATTEMPTS, USER_EVENTS, ORDER_EVENTS);

    /** Cantidad de brokers del clúster (límite para el replication factor) */
    public static final int CANTIDAD_BROKERS = 3;

    private KafkaTopics() {
    }
}
