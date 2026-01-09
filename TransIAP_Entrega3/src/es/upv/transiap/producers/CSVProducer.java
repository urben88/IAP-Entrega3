package es.upv.transiap.producers;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import es.upv.transiap.common.RabbitConnector;

public class CSVProducer {
    public static void main(String[] args) {
        // MATRICULA REAL DE BD
        String matricula = "1032-ERS";
        
        // Formato: matricula, lat, long
        String mensajeCSV = matricula + ", 40.41, -3.70"; 
        String routingKey = "gps.csv";

        try (Connection connection = RabbitConnector.getConnection()) {
            Channel channel = connection.createChannel();
            channel.basicPublish(RabbitConnector.INGESTA_EXCHANGE, routingKey, null, mensajeCSV.getBytes("UTF-8"));
            System.out.println(" [x] Enviado CSV Real: " + matricula);
            channel.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}