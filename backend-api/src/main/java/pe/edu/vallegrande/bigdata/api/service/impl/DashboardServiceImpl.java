package pe.edu.vallegrande.bigdata.api.service.impl;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import pe.edu.vallegrande.bigdata.api.repository.DashboardRepository;
import pe.edu.vallegrande.bigdata.api.service.DashboardService;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

@Service
@RequiredArgsConstructor
public class DashboardServiceImpl implements DashboardService {

    private final DashboardRepository dashboardRepository;

    @Override
    public Mono<List<Map<String, Object>>> findPerformance() {
        return query(dashboardRepository::findPerformance);
    }

    @Override
    public Mono<List<Map<String, Object>>> findCourses() {
        return query(dashboardRepository::findCourses);
    }

    @Override
    public Mono<List<Map<String, Object>>> findTables() {
        return query(dashboardRepository::findTables);
    }

    @Override
    public Mono<List<Map<String, Object>>> findLoads() {
        return query(dashboardRepository::findLoads);
    }

    private <T> Mono<T> query(Callable<T> work){
        return Mono.fromCallable(work).subscribeOn(Schedulers.boundedElastic());
    }
}
