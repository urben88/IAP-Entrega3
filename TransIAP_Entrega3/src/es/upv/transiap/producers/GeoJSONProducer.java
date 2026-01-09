package es.upv.transiap.producers;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import es.upv.transiap.common.RabbitConnector;

public class GeoJSONProducer {
    public static void main(String[] args) {
        // MATRICULA REAL DE BD
        String matricula = "1045-PQJ";
        
        String mensajeJSON = "{ \"type\":\"Feature\", \"geometry\": { \"type\": \"Point\", \"coordinates\": [ 41.38, 2.17 ] }, \"properties\" : { \"vehicle\": \"" + matricula + "\" } }";
        String routingKey = "gps.geojson";

        try (Connection connection = RabbitConnector.getConnection()) {
            Channel channel = connection.createChannel();
            channel.basicPublish(RabbitConnector.INGESTA_EXCHANGE, routingKey, null, mensajeJSON.getBytes("UTF-8"));
            System.out.println(" [x] Enviado GeoJSON Real: " + matricula);
            channel.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}