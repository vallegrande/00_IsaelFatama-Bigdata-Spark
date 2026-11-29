package pe.edu.vallegrande.bigdata.api.repository;

import com.fasterxml.jackson.databind.JsonNode;
import pe.edu.vallegrande.bigdata.api.model.Execution;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public interface ExecutionRepository {

    Execution save(Execution execution);

    Optional<Execution> findById(String id);

    List<Execution> findAll();

    Path outputDirectory(String id);

    Optional<JsonNode> findResult(String id);

    List<JsonNode> findStages(String id);

    String findLog(String id);

    Optional<JsonNode> findQuality(String id);

    List<Map<String, Object>> findRejected(String id);

}
