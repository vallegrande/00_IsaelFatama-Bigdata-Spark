package pe.edu.vallegrande.bigdata.api.dto.response;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

public record ExecutionDetailResponse(ExecutionResponse execution, JsonNode result, List<JsonNode> stages) {
}
