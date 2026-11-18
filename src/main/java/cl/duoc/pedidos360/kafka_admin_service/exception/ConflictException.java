package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Operación no permitida por el estado actual (tópico protegido, ya existe, reducir particiones) -> 409 */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }
}
