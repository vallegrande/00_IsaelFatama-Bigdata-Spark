package pe.edu.vallegrande.bigdata.api.service;

import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

public interface DashboardService {

    Mono<List<Map<String, Object>>> findPerformance();

    Mono<List<Map<String, Object>>> findCourses();

    Mono<List<Map<String, Object>>> findTables();

    Mono<List<Map<String, Object>>> findLoads();
}
