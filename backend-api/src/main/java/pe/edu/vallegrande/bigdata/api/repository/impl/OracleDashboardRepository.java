package pe.edu.vallegrande.bigdata.api.repository.impl;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import pe.edu.vallegrande.bigdata.api.constant.SqlQueries;
import pe.edu.vallegrande.bigdata.api.repository.DashboardRepository;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.*;

@Repository
@RequiredArgsConstructor
public class OracleDashboardRepository implements DashboardRepository {

    private final JdbcTemplate jdbc;

    @Override
    public List<Map<String, Object>> findPerformance() {
        return toJson(jdbc.queryForList(SqlQueries.PERFORMANCE));
    }

    @Override
    public List<Map<String, Object>> findCourses() {
        return toJson(jdbc.queryForList(SqlQueries.COURSES));
    }

    @Override
    public List<Map<String, Object>> findTables() {
        List<Map<String, Object>> tables = new ArrayList<>();
        for (String table : SqlQueries.TABLES) {
            Map<String, Object> status = new LinkedHashMap<>();
            status.put("tabla", table);
            status.putAll(toJson(jdbc.queryForMap(SqlQueries.TABLE_STATUS.formatted(table))));
            tables.add(status);
        }
        return tables;
    }

    @Override
    public List<Map<String, Object>> findLoads() {
        return toJson(jdbc.queryForList(SqlQueries.LOADS));
    }


    private List<Map<String, Object>> toJson(List<Map<String, Object>> rows) {
        return rows.stream().map(this::toJson).toList();
    }

    private Map<String, Object> toJson(Map<String, Object> row) {
        Map<String, Object> json = new LinkedHashMap<>();
        row.forEach((column, value) -> json.put(column.toLowerCase(Locale.ROOT), jsonValue(value)));
        return json;
    }

    private Object jsonValue(Object value) {
        if (value instanceof BigDecimal number) {
            return number.scale() <= 0 ? (Object) number.longValue() : (Object) number.doubleValue();
        }

        if (value instanceof Timestamp moment) {
            return moment.toLocalDateTime().toString();
        }

        return value;
    }


}
