package pe.edu.vallegrande.bigdata.api.repository;

import java.util.List;
import java.util.Map;

public interface DashboardRepository {

    List<Map<String, Object>> findPerformance();

    List<Map<String, Object>> findCourses();

    List<Map<String, Object>> findTables();

    List<Map<String, Object>> findLoads();

}
