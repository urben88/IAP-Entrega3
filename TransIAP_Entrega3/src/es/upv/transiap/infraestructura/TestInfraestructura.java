package es.upv.transiap.infraestructura;

import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Channel;

public class TestInfraestructura {

    public static void main(String[] args) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        
        
        try (Connection connection = factory.newConnection()) {
            
            // Creamos el canal DENTRO del bloque, no en el paréntesis
            Channel channel = connection.createChannel();
            
            System.out.println("✅ Conexión establecida con RabbitMQ correctamente.");

            // Verificamos si existen los Exchanges
            channel.exchangeDeclarePassive("transiap.ingesta");
            channel.exchangeDeclarePassive("traslados.localizaciones");

            System.out.println("✅ Exchanges encontrados. La topología de la Fase 0 es correcta.");
            
            // Cerramos el canal manualmente al final
            channel.close();

        } catch (Exception e) {
            System.err.println("❌ ERROR CRÍTICO: No se encuentra RabbitMQ o los Exchanges no están creados.");
            e.printStackTrace();
        }
    }
}