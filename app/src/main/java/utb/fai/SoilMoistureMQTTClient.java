package utb.fai;

import org.eclipse.paho.client.mqttv3.*;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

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

    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> irrigationTimer;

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
                    } else if (command.equals("get-status")) {
                        if (irrigationSystem.isActive()) {
                            publish("status;irrigation_on");
                        } else {
                            publish("status;irrigation_off");
                        }
                    } else if (command.equals("start-irrigation")) {
                        try {
                            if (irrigationSystem.hasFault()) {
                                publish("fault;IRRIGATION_SYSTEM");
                                return;
                            }

                            if (!irrigationSystem.isActive()) {
                                irrigationSystem.activate();
                            }

                            if (!irrigationSystem.isActive()) {
                                publish("fault;IRRIGATION_SYSTEM");
                                return;
                            }

                            scheduleIrrigationStop();
                            publish("status;irrigation_on");

                        } catch (RuntimeException e) {
                            publish("fault;IRRIGATION_SYSTEM");
                        }
                    } else if (command.equals("stop-irrigation")) {
                        if (irrigationSystem.isActive()) {
                            irrigationSystem.deactivate();
                        }

                        if (irrigationTimer != null) {
                            irrigationTimer.cancel(false);
                            irrigationTimer = null;
                        }

                        publish("status;irrigation_off");
                    }
                    
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            client.connect(options);

            scheduler = Executors.newSingleThreadScheduledExecutor();

            client.subscribe(IN_TOPIC);

            sendHumidity();

            scheduler.scheduleAtFixedRate(this::sendHumidity, 10, 10, TimeUnit.SECONDS);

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

    private void scheduleIrrigationStop() {
        if (irrigationTimer != null) {
            irrigationTimer.cancel(false);
        }

        irrigationTimer = scheduler.schedule(() -> {
            if (irrigationSystem.isActive()) {
                irrigationSystem.deactivate();
            }

            publish("status;irrigation_off");
        }, 30, TimeUnit.SECONDS);
    }

}
