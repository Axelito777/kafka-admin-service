package cl.duoc.pedidos360.kafka_admin_service.security;

import cl.duoc.pedidos360.kafka_admin_service.exception.ForbiddenException;
import cl.duoc.pedidos360.kafka_admin_service.exception.UnauthorizedException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Exige el rol "Admin" en el claim "roles" del JWT.
 * La firma ya la validó el API Gateway; aquí solo leemos el payload (igual que OrderController).
 *  - Sin header Authorization o token ilegible -> 401
 *  - Token legible pero sin "Admin" en roles   -> 403
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AdminRoleInterceptor implements HandlerInterceptor {

    public static final String ROL_REQUERIDO = "Admin";

    private final ObjectMapper objectMapper;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String authHeader = request.getHeader("Authorization");
        if (authHeader == null || authHeader.isBlank()) {
            throw new UnauthorizedException("Falta el header Authorization");
        }

        List<String> roles = extraerRoles(authHeader);
        if (!roles.contains(ROL_REQUERIDO)) {
            log.warn("Acceso denegado a {}: roles={}", request.getRequestURI(), roles);
            throw new ForbiddenException("Se requiere el rol '" + ROL_REQUERIDO + "' para administrar Kafka");
        }
        return true;
    }

    /** Devuelve los roles del token. Si el claim no existe o no es válido, devuelve lista vacía. */
    List<String> extraerRoles(String authHeader) {
        JsonNode rolesNode = extraerClaim(authHeader, "roles");
        List<String> roles = new ArrayList<>();
        if (rolesNode == null || rolesNode.isNull()) {
            return roles;
        }
        if (rolesNode.isArray()) {
            for (JsonNode rol : rolesNode) {
                if (rol.isString()) {
                    roles.add(rol.asString());
                }
            }
        } else if (rolesNode.isString()) {
            roles.add(rolesNode.asString()); // por si viene un solo rol como texto
        }
        return roles;
    }

    /**
     * Decodifica a mano el payload del JWT y devuelve el claim pedido (o null si no existe).
     * Usa Jackson en vez de regex porque "roles" es una lista.
     */
    JsonNode extraerClaim(String authHeader, String claim) {
        if (!authHeader.startsWith("Bearer ")) {
            throw new UnauthorizedException("El header Authorization debe tener el formato 'Bearer <token>'");
        }
        try {
            String token = authHeader.substring(7).trim();
            String[] partes = token.split("\\.");
            String payload = partes[1];

            int resto = payload.length() % 4;
            if (resto == 2) payload += "==";
            else if (resto == 3) payload += "=";

            String payloadJson = new String(Base64.getUrlDecoder().decode(payload), StandardCharsets.UTF_8);
            JsonNode claims = objectMapper.readTree(payloadJson);
            return claims == null ? null : claims.get(claim);
        } catch (Exception e) {
            log.warn("No se pudo leer el token: {}", e.getMessage());
            throw new UnauthorizedException("Token JWT ilegible");
        }
    }
}
