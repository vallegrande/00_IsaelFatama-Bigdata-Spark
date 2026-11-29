package pe.edu.vallegrande.bigdata.api.service;

import com.fasterxml.jackson.databind.JsonNode;
import pe.edu.vallegrande.bigdata.api.dto.request.CreateExecutionRequest;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionDetailResponse;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

public interface ExecutionService {

    Mono<ExecutionResponse> create(CreateExecutionRequest request);

    Flux<ExecutionResponse> findAll();

    Mono<ExecutionDetailResponse> findById(String id);

    Mono<String> findLog(String id);

    Mono<JsonNode> findQuality(String id);

    Mono<List<Map<String, Object>>> findRejected(String id);
}
