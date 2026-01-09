package es.upv.transiap.common;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;


public class RabbitConnector {

    private static final String HOST = "localhost";

    public static Connection getConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        // Usamos los valores por defecto (guest/guest)
        return factory.newConnection();
    }
    
    /**
     * Constantes compartidas para asegurar la integridad de la topología.
     */
    public static final String INGESTA_EXCHANGE = "transiap.ingesta";
    public static final String DISTRIBUCION_EXCHANGE = "traslados.localizaciones";
}