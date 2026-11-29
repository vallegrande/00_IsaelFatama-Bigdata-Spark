package pe.edu.vallegrande.bigdata.api.repository.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.springframework.stereotype.Repository;
import pe.edu.vallegrande.bigdata.api.config.AppProperties;
import pe.edu.vallegrande.bigdata.api.model.Execution;
import pe.edu.vallegrande.bigdata.api.repository.ExecutionRepository;
import pe.edu.vallegrande.bigdata.contracts.WorkerProtocol;

import javax.swing.text.html.Option;
import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Stream;

@Repository
@RequiredArgsConstructor
@Slf4j
public class FileExecutionRepository implements ExecutionRepository {

    private static final String EXECUTION_FILE = "execution.json";

    private static final int LOG_LINES = 200;

    private static final Charset LEGACY_CHARSET = Charset.forName("windows-1252");

    private static final String CSV = ".csv";

    private static final String BOM = "\uFEFF";

    private static final String REASON_SEPARATOR = "\\s*[|;,]\\s*";

    private final AppProperties properties;

    private final ObjectMapper objectMapper;


    @Override
    public Execution save(Execution execution) {
        try {
            Path directory = Files.createDirectories(outputDirectory(execution.id()));
            objectMapper.writeValue(directory.resolve(EXECUTION_FILE).toFile(), execution);
            return execution;
        } catch (IOException error) {
            throw new UncheckedIOException("No se pudo guardar la ejecucion: " + execution.id(), error);
        }
    }

    @Override
    public Optional<Execution> findById(String id) {
        return read(outputDirectory(id).resolve(EXECUTION_FILE));
    }

    @Override
    public List<Execution> findAll() {
        if (!Files.isDirectory(properties.jobsDirectory())) {
            return List.of();
        }

        try (Stream<Path> directories = Files.list(properties.jobsDirectory())) {
            return directories.map(directary -> read(directary.resolve(EXECUTION_FILE)))
                    .flatMap(Optional::stream)
                    .sorted(Comparator.comparing(Execution::startedAt).reversed())
                    .toList();

        } catch (IOException error) {
            throw new UncheckedIOException("No se pudieron listar las ejecuciones", error);
        }
    }

    @Override
    public Path outputDirectory(String id) {
        return properties.jobsDirectory().resolve(id);
    }

    @Override
    public Optional<JsonNode> findResult(String id) {
        return readJson(outputDirectory(id).resolve(WorkerProtocol.RESULT_FILE));
    }

    @Override
    public List<JsonNode> findStages(String id) {
        List<JsonNode> stages = new ArrayList<>();
        for (String line : lines(outputDirectory(id).resolve(WorkerProtocol.EVENTS_FILE))) {
            try {
                stages.add(objectMapper.readTree(line));
            } catch (IOException error) {
                log.warn("El evento no se puede leer en la ejecucion: {} ", id);
            }
        }
        return stages;
    }

    @Override
    public String findLog(String id) {
        Path file = outputDirectory(id).resolve(WorkerProtocol.LOG_FILE);
        if (!Files.isRegularFile(file)) {
            return "";
        }

        try {
            List<String> lines = decode(Files.readAllBytes(file)).lines().toList();
            return String.join("\n", lines.subList(Math.max(0, lines.size() - LOG_LINES), lines.size()));
        } catch (IOException error) {
            log.warn("No se pudo leer: {}", file, error);
            return "";
        }
    }

    @Override
    public Optional<JsonNode> findQuality(String id) {
        return readJson(outputDirectory(id).resolve(WorkerProtocol.QUALITY_FILE));
    }

    @Override
    public List<Map<String, Object>> findRejected(String id) {
        Path file = outputDirectory(id).resolve(WorkerProtocol.QUARANTINE).resolve(WorkerProtocol.REJECTED_TABLE + CSV);
        if (!Files.isRegularFile(file)) {
            return List.of();
        }

        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8); CSVParser parser =
                format.parse(reader)) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (CSVRecord record : parser) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("tabla", record.get(0).replace(BOM, ""));
                row.put("fila", Long.parseLong(record.get(1)));
                row.put("clave", record.get(2));
                row.put("motivos", List.of(record.get(3).split(REASON_SEPARATOR)));
                row.put("registro", objectMapper.readTree(record.get(4)));
                rows.add(row);
            }
            return rows;
        } catch (IOException error) {
            throw new UncheckedIOException("No se pudieron leer las filas rechazadas de: " + id, error);
        }
    }

    private List<String> lines(Path file) {
        if (!Files.isRegularFile(file)) {
            return List.of();
        }

        try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
            return lines.filter(line -> !line.isBlank()).toList();
        } catch (IOException | UncheckedIOException error) {
            log.warn("No se pudo leer {}", file, error);
            return List.of();
        }
    }

    private Optional<Execution> read(Path file) {
        if (!Files.isRegularFile(file)) {
            return Optional.empty();
        }

        try {
            return Optional.of(objectMapper.readValue(file.toFile(), Execution.class));
        } catch (IOException error) {
            log.warn("No se pudo leer {}", file, error);
            return Optional.empty();
        }
    }

    private String decode(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException error) {
            return new String(bytes, LEGACY_CHARSET);
        }
    }

    private Optional<JsonNode> readJson(Path file) {
        if (!Files.isRegularFile(file)) {
            return Optional.empty();
        }

        try {
            return Optional.of(objectMapper.readTree(file.toFile()));
        } catch (IOException error) {
            log.warn("No se pudo leer {} ", file, error);
            return Optional.empty();
        }
    }
}
