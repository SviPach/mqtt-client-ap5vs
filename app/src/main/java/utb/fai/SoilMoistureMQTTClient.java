package utb.fai;

import org.eclipse.paho.client.mqttv3.*;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

import java.nio.charset.StandardCharsets;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private static final String BROKER = "tcp://localhost:1883";
    private static final String IN_TOPIC = "topic/device1/in";
    private static final String OUT_TOPIC = "topic/device1/out";

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {

        try {
            client = new MqttClient(BROKER, MqttClient.generateClientId());

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);

            client.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    System.out.println("MQTT connection lost");
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(message.getPayload(), StandardCharsets.UTF_8);

                    if (command.equals("get-humidity")) {
                        sendHumidity();
                    }
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            client.connect(options);

            client.subscribe(IN_TOPIC);

            sendHumidity();

        } catch (MqttException e) {
            e.printStackTrace();
        }

    }

    private void publish(String message) {
        try {
            if (client.isConnected()) {
                MqttMessage mqttMessage = new MqttMessage(message.getBytes(StandardCharsets.UTF_8));

                client.publish(OUT_TOPIC, mqttMessage);
            }
        } catch (MqttException e) {
            e.printStackTrace();
        }
    }

    private void sendHumidity() {
        try {
            float humidity = humiditySensor.readRAWValue();

            if (humiditySensor.hasFault()) {
                publish("fault;HUMIDITY_SENSOR");
                return;
            }

            publish("humidity;" + humidity);

        } catch (RuntimeException e) {
            e.printStackTrace();
        }
    }

}
