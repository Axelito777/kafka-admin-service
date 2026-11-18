package cl.duoc.pedidos360.kafka_admin_service.exception;

/** Tópico o grupo inexistente -> 404 */
public class ResourceNotFoundException extends RuntimeException {
    public ResourceNotFoundException(String message) {
        super(message);
    }
}
