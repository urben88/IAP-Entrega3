package es.upv.transiap.producers;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import es.upv.transiap.common.RabbitConnector;

public class KMLProducer {
    public static void main(String[] args) {
        // MATRICULA REAL DE BD
        String matricula = "0245-MQL";
        
        String mensajeKML = "<kml><Placemark><Point><coordinates>39.48, -0.34</coordinates></Point><Vehicle id=\"" + matricula + "\"/></Placemark></kml>";
        String routingKey = "gps.kml";

        try (Connection connection = RabbitConnector.getConnection()) {
            Channel channel = connection.createChannel();
            channel.basicPublish(RabbitConnector.INGESTA_EXCHANGE, routingKey, null, mensajeKML.getBytes("UTF-8"));
            System.out.println(" [x] Enviado KML Real: " + matricula);
            channel.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}