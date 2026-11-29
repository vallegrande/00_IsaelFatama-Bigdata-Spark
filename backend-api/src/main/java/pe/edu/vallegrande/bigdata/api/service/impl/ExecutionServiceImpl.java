package pe.edu.vallegrande.bigdata.api.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import pe.edu.vallegrande.bigdata.api.config.AppProperties;
import pe.edu.vallegrande.bigdata.api.dto.request.CreateExecutionRequest;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionDetailResponse;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionResponse;
import pe.edu.vallegrande.bigdata.api.exception.BadRequestException;
import pe.edu.vallegrande.bigdata.api.exception.NotFoundException;
import pe.edu.vallegrande.bigdata.api.model.Execution;
import pe.edu.vallegrande.bigdata.api.model.ExecutionStatus;
import pe.edu.vallegrande.bigdata.api.model.JobInput;
import pe.edu.vallegrande.bigdata.api.repository.ExecutionRepository;
import pe.edu.vallegrande.bigdata.api.service.ExecutionService;
import pe.edu.vallegrande.bigdata.api.service.JobService;
import pe.edu.vallegrande.bigdata.api.worker.WorkerLauncher;
import pe.edu.vallegrande.bigdata.contracts.JobType;
import pe.edu.vallegrande.bigdata.contracts.WorkerProtocol;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class ExecutionServiceImpl implements ExecutionService {

    private final AppProperties properties;

    private final JobService jobService;

    private final ExecutionRepository executionRepository;

    private final WorkerLauncher workerLauncher;

    @Override
    public Mono<ExecutionResponse> create(CreateExecutionRequest request) {
        return Mono.fromCallable(() -> {
            JobType type = jobService.resolve(request.jobType());
            if (!workerLauncher.isBuilt(type)) {
                throw new BadRequestException("El job no esta compilado. Ejecute mvn -pl spark/" + type.module() + " -am " +
                        "package -DskipTest");
            }

            String id = UUID.randomUUID().toString();
            Path input = resolveInput(type, request, id);
            Execution execution = executionRepository.save(Execution.builder()
                    .id(id)
                    .jobType(type)
                    .status(ExecutionStatus.RUNNING)
                    .dataset(JobInput.of(type) == JobInput.DATASET ? request.dataset() : null)
                    .sourceExecutionId(JobInput.of(type) == JobInput.EXECUTION ? request.sourceExecutionId() : null)
                    .startedAt(Instant.now())
                    .build());

            runInBackground(execution, input);
            return ExecutionResponse.of(execution);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Flux<ExecutionResponse> findAll() {
        return Mono.fromCallable(executionRepository::findAll)
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable)
                .map(ExecutionResponse::of);
    }

    @Override
    public Mono<ExecutionDetailResponse> findById(String id) {
        return Mono.fromCallable(() -> {
            Execution execution = find(id);
            return new ExecutionDetailResponse(ExecutionResponse.of(execution),
                    executionRepository.findResult(id).orElse(null), executionRepository.findStages(id));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<String> findLog(String id) {
        return Mono.fromCallable(() -> {
            find(id);
            return executionRepository.findLog(id);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<JsonNode> findQuality(String id) {
        return Mono.fromCallable(() -> {
            find(id);
            return executionRepository.findQuality(id).orElseThrow(() -> new NotFoundException("La ejecucion con id: " + id + " no tiene reporte de calidad"));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<List<Map<String, Object>>> findRejected(String id) {
        return Mono.fromCallable(()->{
            find(id);
            return executionRepository.findRejected(id);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private void runInBackground(Execution execution, Path input) {
        Mono.fromCallable(() -> workerLauncher.run(execution.jobType(), input,
                        executionRepository.outputDirectory(execution.id())))
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(error -> {
                    log.error("No se pudo lanzar el job {}", execution.jobType(), error);
                    return Mono.just(WorkerProtocol.EXIT_FAILED);
                })
                .subscribe(exitCode -> {
                    Execution finished = executionRepository.save(execution.finished(exitCode, Instant.now()));
                    log.info("Ejecucion {} ({}) terminó con estado {}", finished.id(), finished.jobType(),
                            finished.status());
                });
    }

    private Execution find(String id) {
        return executionRepository.findById(id).orElseThrow(() -> new NotFoundException("No existe la ejecución: " + id));
    }

    private Path sourceDirectory(String sourceExecutionId) {
        if (sourceExecutionId == null | sourceExecutionId.isBlank()) {
            throw new BadRequestException("Eliga la ejecución que se va a cargar");
        }

        Execution source = find(sourceExecutionId);

        if (source.jobType() != JobType.RENDIMIENTO_ACADEMICO || source.status() != ExecutionStatus.SUCCEEDED) {
            throw new BadRequestException("Solo se puede cargar una ejecución de un job que terminó bien");
        }

        Path directory = executionRepository.outputDirectory(source.id());
        if (!Files.isDirectory(directory.resolve(WorkerProtocol.GOLD))) {
            throw new BadRequestException("La ejecucion " + source.id() + ", no tiene resultado para cargar");
        }
        return directory;
    }

    private Path datasetDirectory(String dataset) {
        if (dataset == null || !jobService.findDatasets().contains(dataset)) {
            throw new BadRequestException("Escoje un dataset de : " + jobService.findDatasets());
        }

        return properties.datasetsDirectory().resolve(dataset);
    }

    private Path resolveInput(JobType type, CreateExecutionRequest request, String id) {
        return switch (JobInput.of(type)) {
            case DATASET -> datasetDirectory(request.dataset());
            case EXECUTION -> sourceDirectory(request.sourceExecutionId());
            case NONE -> executionRepository.outputDirectory(id);
        };
    }
}
