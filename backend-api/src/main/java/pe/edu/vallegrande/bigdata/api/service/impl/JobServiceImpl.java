package pe.edu.vallegrande.bigdata.api.service.impl;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import pe.edu.vallegrande.bigdata.api.config.AppProperties;
import pe.edu.vallegrande.bigdata.api.dto.response.JobResponse;
import pe.edu.vallegrande.bigdata.api.exception.BadRequestException;
import pe.edu.vallegrande.bigdata.api.service.JobService;
import pe.edu.vallegrande.bigdata.contracts.JobType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

@Service
@RequiredArgsConstructor
public class JobServiceImpl implements JobService {

    private final AppProperties properties;

    @Override
    public List<JobResponse> findAll() {
        return Arrays.stream(JobType.values()).map(JobResponse::of).toList();
    }

    @Override
    public List<String> findDatasets() {
        if (!Files.isDirectory(properties.datasetsDirectory())) {
            return List.of();
        }
        try (Stream<Path> folders = Files.list(properties.datasetsDirectory())) {
            return folders.filter(Files::isDirectory).map(folder -> folder.getFileName().toString()).sorted().toList();
        } catch (IOException error) {
            throw new UncheckedIOException("No se pudieron listar los datasets: ", error);
        }
    }

    @Override
    public JobType resolve(String name) {
        try {
            return JobType.valueOf(name.trim().replace('-', '_').toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new BadRequestException("No existe el job: " + name);
        }
    }
}
