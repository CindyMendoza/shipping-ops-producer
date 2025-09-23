package com.bootcamp.kafka.shipping_ops_producer.service;
import com.bootcamp.kafka.shipping_ops_producer.api.ShipmentRequest;
import com.bootcamp.kafka.shipping_ops_producer.avro.ShipmentEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {
    private final KafkaTemplate<String, ShipmentEvent> kafkaTemplate;
    private final ReactiveRedisTemplate<String, String> reactiveRedisTemplate;
    private final ObjectMapper objectMapper;

    // Guarda el JSON en Redis por 1 hora
    private static final long REDIS_TTL = 3600;

    public Mono<Void> processAndSendShipment(ShipmentRequest request) {

        // Guardar snapshot en Redis
        return saveSnapshotToRedis(request)
                .then(Mono.defer(() -> {
                    // Publicar a Kafka
                    return sendEventToKafka(request);
                }))
                .doOnSuccess(v -> log.info("Successfully processed : {}", request.getShipmentId()))
                .doOnError(e -> log.error("Failed to process : {}", request.getShipmentId(), e));
    }

    private Mono<Boolean> saveSnapshotToRedis(ShipmentRequest request) {
        String redisKey = "ship:event:" + request.getShipmentId();
        try {
            String jsonRequest = objectMapper.writeValueAsString(request);
            log.info("Saving snapshot to Redis with key: {}", redisKey);

            return reactiveRedisTemplate.opsForValue().set(redisKey, jsonRequest, Duration.ofSeconds(REDIS_TTL));
        } catch (JsonProcessingException e) {
            log.error("Error serializing request to JSON for Redis", e);
            return Mono.error(e);
        }
    }

    private Mono<Void> sendEventToKafka(ShipmentRequest request) {
        ShipmentEvent avroEvent = ShipmentEvent.newBuilder()
                .setShipmentId(request.getShipmentId())
                .setOrderId(request.getOrderId())
                .setCustomerId(request.getCustomerId())
                .setAddress(request.getAddress())
                .setCity(request.getCity())
                .setPostalCode(request.getPostalCode())
                .setServiceLevel(request.getServiceLevel())
                .setRequestedAt(request.getRequestedAt())
                .setAttemptNumber(request.getAttemptNumber())
                .setCorrelationId(request.getCorrelationId())
                .setEventTimestamp(Instant.now().toString())
                .build();

        String topic = "logistics.shipments.v1";
        log.info("Sending Avro event to Kafka topic: {}", topic);

        return Mono.fromFuture(kafkaTemplate.send(topic, request.getShipmentId(), avroEvent)).then();
    }
}
