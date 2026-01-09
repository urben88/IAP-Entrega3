package es.upv.transiap.common;

import es.upv.iap.pvalderas.http.HTTPClient; 

public class SntnClient {

    private static final String BASE_URL = "https://pedvalar.webs.upv.es/iap/rest/sntn";
    private static final String MIME = "application/json";

    public static String getAppKey(String matricula) {
        try {
            // 1. Hacemos la petición
            String json = HTTPClient.get(BASE_URL + "/key/" + matricula, MIME);
            
            // 2. Simplificación máxima: El JSON es {"appKey": "VALOR"}
            // Cortamos por los dos puntos ":" y cogemos la segunda parte
            String[] partes = json.split(":");
            
            // 3. Limpiamos comillas, llaves y espacios del valor
            // partes[1] será algo como: "VALOR"}
            return partes[1].replace("\"", "").replace("}", "").trim();
            
        } catch (Exception e) {
            System.err.println("Error SNTN Key: " + e.getMessage());
            return "NO-KEY";
        }
    }

    public static String getTimestamp() {
        try {
            String json = HTTPClient.get(BASE_URL + "/timestamp", MIME);
            
            // Misma lógica: {"timeStamp": "VALOR"} -> Cortar y limpiar
            String[] partes = json.split(":");
            return partes[1].replace("\"", "").replace("}", "").trim();
            
        } catch (Exception e) {
            System.err.println("Error SNTN Time: " + e.getMessage());
            return String.valueOf(System.currentTimeMillis());
        }
    }
    
    // Main para probar
    public static void main(String[] args) {
        System.out.println("Key:  " + getAppKey("1111-KML"));
        System.out.println("Time: " + getTimestamp());
    }
}