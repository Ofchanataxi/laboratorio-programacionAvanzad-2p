package ec.edu.espe.sensoresbiblioteca.controller;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import ec.edu.espe.sensoresbiblioteca.service.SensorService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

@RestController
@RequestMapping("/api/sensor")
public class SensorController {
    private final SensorService service;

    public SensorController(SensorService service) {
        this.service = service;
    }

    //Crear una nueva lectura del sensor
    @PostMapping
    public Mono<SensorReading> createReading(@RequestBody SensorReading sensorReading) {
        if(sensorReading.getTimestamp() == null) {
            sensorReading.setTimestamp(Instant.now());
        }

        return service.save(sensorReading);
    }

    //Devolver todas las lecturas almacenadas
    @GetMapping
    public Flux<SensorReading> getAllReadings() {
        return service.getAll();
    }

    //Stream de lecturas en tiempo real usando Server-Sent events (SSE)
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<SensorReading> streamReadings(){
        return service.streamAll();
    }

    //Devolver el promedio de temperaturas calculadas de forma asincrona
    @GetMapping(value = "/average")
    public Mono<Double> getAverageReading(){
        return service.calculateAverageAsync();
    }
}
