package com.bootcamp.kafka.shipping_ops_producer.api;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
@Getter
@Setter
@ToString
@NoArgsConstructor
public class ShipmentRequest {
    @NotBlank(message = "shipmentId is required")
    private String shipmentId;

    @NotBlank(message = "orderId is required")
    private String orderId;

    @NotBlank(message = "customerId is required")
    private String customerId;

    @NotBlank(message = "address is required")
    private String address;

    @NotBlank(message = "city is required")
    private String city;

    @NotBlank(message = "postalCode is required")
    private String postalCode;

    @NotBlank(message = "serviceLevel is required")
    private String serviceLevel;

    @NotNull(message = "requestedAt is required")
    private String requestedAt;

    @NotNull(message = "attemptNumber is required")
    private Integer attemptNumber;

    @NotBlank(message = "correlationId is required")
    private String correlationId;

    @NotBlank(message = "status is required")
    private String status;
}
