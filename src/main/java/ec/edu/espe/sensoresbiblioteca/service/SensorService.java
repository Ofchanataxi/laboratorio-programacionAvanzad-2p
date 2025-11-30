package ec.edu.espe.sensoresbiblioteca.service;

import ec.edu.espe.sensoresbiblioteca.model.SensorReading;
import ec.edu.espe.sensoresbiblioteca.repository.SensorReadingRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Service
public class SensorService {
    private final SensorReadingRepository repository;

    public SensorService(SensorReadingRepository repository) {
        this.repository = repository;
    }

    //Guardar lectura y devuelve un mono con la lectura guardada
    public Mono<SensorReading> save(SensorReading sensorReading) {
        repository.save(sensorReading);
        return Mono.just(sensorReading);
    }

    //Devuelve todas las lecturas como un flux
    public Flux<SensorReading> getAll(){
        return repository.findAll();
    }

    //Devuelve el stream en tiempo real
    public Flux<SensorReading> streamAll(){
        return repository.streamAll();
    }

    //Calcular el promedio de temperaturas de forma asincrona
    public Mono<Double> calculateAverageAsync(){
        return repository.findAll()
                .map(SensorReading::getTemperature)
                .collectList()
                .flatMap(list -> Mono.fromCallable(() -> {
                    Thread.sleep(1000);

                    //Calculamos al promedio de la lista
                    return list.stream()
                            .mapToDouble(Double::doubleValue)
                            .average()
                            .orElse(Double.NaN);
                }))
                .subscribeOn(Schedulers.boundedElastic());
    }
}
