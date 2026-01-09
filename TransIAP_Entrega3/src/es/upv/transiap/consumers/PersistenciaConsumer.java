package es.upv.transiap.consumers;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.AMQP;

import es.upv.transiap.common.RabbitConnector;
import dao.DAOFactory;
import dao.LocalizacionGPSDAO;
import dao.TrasladoDAO;
import domain.LocalizacionGPS;
import domain.Traslado;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class PersistenciaConsumer {

    private static final String QUEUE_NAME = "cola.guardado.bd";

    public static void main(String[] args) {
        try {
            // 1. Configuración DAO (Fase 4.1)
            // Conectamos a la BD MySQL local (usuario root, sin pass, o según tu config)
            DAOFactory daoFactory = DAOFactory.getCurrentInstance();
            daoFactory.connect("localhost", "3306", "root", "", "stc");
            
            LocalizacionGPSDAO locDAO = daoFactory.getLocalizacionGPSDAO();
            TrasladoDAO trasladoDAO = daoFactory.getTrasladoDAO();
            
            System.out.println(" [v] Conexión a Base de Datos STC establecida.");

            // 2. Conexión RabbitMQ
            Connection connection = RabbitConnector.getConnection();
            Channel channel = connection.createChannel();
            channel.basicQos(1);

            System.out.println(" [*] Persistencia esperando en " + QUEUE_NAME);

            // 3. Consumidor
            DefaultConsumer consumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] body) throws IOException {
                    
                    String json = new String(body, StandardCharsets.UTF_8);
                    System.out.println(" [DB] Recibido para guardar: " + json);

                    try {
                        // A. Parsing manual del JSON Canónico
                        // {"coordenadas": { "latitud": 39.48, "longitud": -0.34 }, "vehiculo": "1111-KML", ...}
                        String matricula = extractJsonValue(json, "vehiculo");
                        String latStr = extractJsonValue(json, "latitud");
                        String lonStr = extractJsonValue(json, "longitud");

                        double lat = Double.parseDouble(latStr);
                        double lon = Double.parseDouble(lonStr);

                        // B. Lógica de Negocio con DAO (Fase 4.2)
                        // Buscamos el traslado activo de este camión
                        Traslado traslado = trasladoDAO.getTrasladoActivoPorVehiculo(matricula);

                        if (traslado != null) {
                            // Crear objeto Localizacion
                            LocalizacionGPS loc = new LocalizacionGPS();
                            loc.setLatitud(lat);
                            loc.setLongitud(lon);
                            loc.setTraslado(traslado);
                            
                            // Guardar en BD
                            locDAO.saveLocalizacionGPS(loc);
                            
                            // Actualizar última posición
                            trasladoDAO.updateUltimaLocalizaionTraslado(traslado, loc);
                            
                            System.out.println("   [OK] Guardado en BD para traslado ID: " + traslado.getId());
                        } else {
                            System.err.println("   [!] No hay traslado activo para matrícula: " + matricula);
                        }

                    } catch (Exception e) {
                        System.err.println("   [X] Error guardando en BD: " + e.getMessage());
                        // e.printStackTrace();
                    }
                }
            };

            channel.basicConsume(QUEUE_NAME, true, consumer);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // Helper simple para extraer valores del JSON plano
    private static String extractJsonValue(String json, String key) {
        String search = "\"" + key + "\":";
        int start = json.indexOf(search);
        if (start == -1) return "0"; // Fallback numérico
        
        start += search.length();
        // Saltamos espacios o comillas si las hay
        while (json.charAt(start) == ' ' || json.charAt(start) == '"') start++;
        
        int end = start;
        // Buscamos el fin del valor (coma, cierre de llave o cierre de comilla)
        while (end < json.length() && json.charAt(end) != ',' && json.charAt(end) != '}' && json.charAt(end) != '"') {
            end++;
        }
        return json.substring(start, end).trim();
    }
}