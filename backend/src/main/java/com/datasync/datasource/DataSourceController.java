package com.datasync.datasource;

import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.datasource.dto.DataSourceResponse;
import com.datasync.datasource.dto.TableInfo;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/datasources")
public class DataSourceController {

    private final DataSourceService service;

    public DataSourceController(DataSourceService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public DataSourceResponse create(@Valid @RequestBody CreateDataSourceRequest request) {
        return DataSourceResponse.from(service.create(request));
    }

    @PostMapping("/{id}/test")
    public Map<String, Boolean> testConnection(@PathVariable Long id) {
        boolean success = service.testConnection(id);
        return Map.of("success", success);
    }

    @GetMapping
    public List<DataSourceResponse> list() {
        return service.listAll().stream()
                .map(DataSourceResponse::from)
                .toList();
    }

    @GetMapping("/{id}")
    public DataSourceResponse getById(@PathVariable Long id) {
        return service.getById(id)
                .map(DataSourceResponse::from)
                .orElseThrow(() -> new IllegalArgumentException("Data source not found"));
    }

    @PutMapping("/{id}")
    public DataSourceResponse update(@PathVariable Long id, @Valid @RequestBody CreateDataSourceRequest request) {
        return DataSourceResponse.from(service.update(id, request));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable Long id) {
        service.delete(id);
    }

    @GetMapping("/{id}/tables")
    public List<TableInfo> listTables(@PathVariable Long id) {
        return service.listTables(id);
    }

    @GetMapping("/{id}/tables/schema")
    public ColumnInfo getTableSchema(
            @PathVariable Long id,
            @RequestParam String schemaName,
            @RequestParam String tableName) {
        return service.getTableSchema(id, schemaName, tableName);
    }
}
