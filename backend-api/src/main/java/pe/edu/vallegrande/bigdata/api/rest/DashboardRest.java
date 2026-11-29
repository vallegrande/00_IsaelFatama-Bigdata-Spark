package pe.edu.vallegrande.bigdata.api.rest;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pe.edu.vallegrande.bigdata.api.constant.ApiPaths;
import pe.edu.vallegrande.bigdata.api.service.DashboardService;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

@Tag(name = "Dashboard", description = "Consultas de solo lectura")
@RestController
@RequestMapping(ApiPaths.DASHBOARD)
@RequiredArgsConstructor
public class DashboardRest {

    private final DashboardService dashboardService;

    @GetMapping(ApiPaths.PERFORMANCE)
    @Operation(summary = "Rendimiento de cada estudiante")
    public Mono<List<Map<String, Object>>> findPerformance(){
        return dashboardService.findPerformance();
    }


    @GetMapping(ApiPaths.COURSES)
    @Operation(summary = "Resumen de cursos")
    public Mono<List<Map<String, Object>>> findCourses(){
        return dashboardService.findCourses();
    }


    @GetMapping(ApiPaths.TABLES)
    @Operation(summary = "Resumen de tablas")
    public Mono<List<Map<String, Object>>> findTables(){
        return dashboardService.findTables();
    }


    @GetMapping(ApiPaths.LOADS)
    @Operation(summary = "Proceso de carga")
    public Mono<List<Map<String, Object>>> findLoads(){
        return dashboardService.findLoads();
    }
}
