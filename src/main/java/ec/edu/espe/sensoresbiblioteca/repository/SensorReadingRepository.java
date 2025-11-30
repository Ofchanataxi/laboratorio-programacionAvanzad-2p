package ec.edu.espe.sensoresbiblioteca.repository;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class SensorReadingRepository {
    private final List<SensorReading> storage = new CopyOnWriteArrayList<>();

    private final Sinks.Many<SensorReading> sink = Sinks.many().multicast().onBackpressureBuffer();

    //Guarda una lectura y la emite al stream
    public void save(SensorReading reading) {
        storage.add(reading);
        sink.tryEmitNext(reading);
    }

    //Devuelve todas las lecturas almacenadas
    public Flux<SensorReading> findAll() {
        return Flux.fromIterable(storage);
    }

    //Stream de lecturas(cada nueva lectura se va a emitir)
    public Flux<SensorReading> streamAll() {
        return sink.asFlux();
    }
}
