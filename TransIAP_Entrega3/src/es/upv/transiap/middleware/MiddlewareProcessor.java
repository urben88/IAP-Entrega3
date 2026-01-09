package es.upv.transiap.middleware;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;

import es.upv.transiap.common.RabbitConnector;
import es.upv.transiap.common.SntnClient;

public class MiddlewareProcessor {

    private static final String QUEUE_NAME = "cola.procesador.raw";

    public static void main(String[] args) {
        try {
            // 1. Conexión Persistente (No usamos try-with-resources para mantenerlo vivo)
            Connection connection = RabbitConnector.getConnection();
            Channel channel = connection.createChannel();

            // Aseguramos que la infraestructura existe (Idempotencia)
            channel.basicQos(1); // Procesar mensajes de 1 en 1 (Fair dispatch)
            
            System.out.println(" [*] Middleware esperando mensajes en " + QUEUE_NAME);

            // 2. Definición del Consumidor
            DefaultConsumer consumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, 
                                           AMQP.BasicProperties properties, byte[] body) throws IOException {
                    
                    String mensajeRaw = new String(body, StandardCharsets.UTF_8);
                    String routingKey = envelope.getRoutingKey();
                    
                    System.out.println("\n[⬇] Recibido (" + routingKey + "): " + mensajeRaw);

                    try {
                        // A. Estrategia de Parsing según Routing Key (Patrón Strategy simplificado)
                        String[] datos = null; // [matricula, lat, long]
                        
                        if (routingKey.endsWith("csv")) {
                            datos = parseCSV(mensajeRaw);
                        } else if (routingKey.endsWith("kml")) {
                            datos = parseKML(mensajeRaw);
                        } else if (routingKey.endsWith("geojson")) {
                            datos = parseGeoJSON(mensajeRaw);
                        } else {
                            System.err.println(" [!] Formato no soportado: " + routingKey);
                            return; // Descartamos mensaje (o enviaríamos a Dead Letter Queue)
                        }

                        if (datos != null) {
                            String matricula = datos[0];
                            String latitud = datos[1];
                            String longitud = datos[2];

                            // B. Enriquecimiento (Content Enricher) - Llamada a SNTN
                            String authKey = SntnClient.getAppKey(matricula);
                            String timestamp = SntnClient.getTimestamp();

                            // C. Construcción del JSON Canónico (TransIAP-loc/JSON)
                            String jsonCanonico = buildJson(matricula, latitud, longitud, authKey, timestamp);

                            // D. Republicación al Fanout (Distribución)
                            channel.basicPublish(RabbitConnector.DISTRIBUCION_EXCHANGE, "", null, jsonCanonico.getBytes());
                            System.out.println("[⬆] Publicado (Fanout): " + jsonCanonico);
                        }

                    } catch (Exception e) {
                        System.err.println(" [X] Error procesando mensaje: " + e.getMessage());
                        e.printStackTrace();
                    }
                }
            };

            // 3. Inicio del consumo (AutoAck = true para simplificar en esta práctica)
            channel.basicConsume(QUEUE_NAME, true, consumer);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // --- Helpers de Parsing Manual (Sin librerías pesadas) ---

    private static String[] parseCSV(String msg) {
        // Formato: matricula, lat, long
        String[] partes = msg.split(",");
        if (partes.length >= 3) {
            return new String[] { partes[0].trim(), partes[1].trim(), partes[2].trim() };
        }
        return null;
    }

    private static String[] parseKML(String msg) {
        // Formato XML: Buscar tags manualmente
        String matricula = extractTag(msg, "Vehicle id=\"", "\"");
        // Las coordenadas en KML suelen ser "long,lat" o "lat,long". Asumimos lat,long para simplificar
        // o extraemos de <coordinates>lat, long</coordinates>
        String coordsRaw = extractTag(msg, "<coordinates>", "</coordinates>");
        if (matricula != null && coordsRaw != null) {
            String[] coords = coordsRaw.split(",");
            return new String[] { matricula, coords[0].trim(), coords[1].trim() };
        }
        return null;
    }

    private static String[] parseGeoJSON(String msg) {
        // Formato JSON: Buscar claves manualmente
        String matricula = extractTag(msg, "\"vehicle\": \"", "\"");
        // Coordenadas en GeoJSON array: [lat, long]
        String coordsBlock = extractTag(msg, "\"coordinates\": [", "]");
        if (matricula != null && coordsBlock != null) {
            String[] coords = coordsBlock.split(",");
            return new String[] { matricula, coords[0].trim(), coords[1].trim() };
        }
        return null;
    }

    // Helper para construir el JSON final limpio
    private static String buildJson(String mat, String lat, String lon, String auth, String ts) {
        return String.format(
            "{" +
                "\"coordenadas\": { \"latitud\": %s, \"longitud\": %s }," +
                "\"vehiculo\": \"%s\"," +
                "\"auth\": \"%s\"," +
                "\"timestamp\": \"%s\"" +
            "}", 
            lat, lon, mat, auth, ts
        );
    }

    // Helper genérico para extraer texto entre dos delimitadores
    private static String extractTag(String source, String startTag, String endTag) {
        int start = source.indexOf(startTag);
        if (start == -1) return null;
        start += startTag.length();
        int end = source.indexOf(endTag, start);
        if (end == -1) return null;
        return source.substring(start, end).trim();
    }
}