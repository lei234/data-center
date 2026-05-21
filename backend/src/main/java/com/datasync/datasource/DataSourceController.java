package com.datasync.datasource;

import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.datasource.dto.CreateDataSourceRequest;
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
    public DataSource create(@Valid @RequestBody CreateDataSourceRequest request) {
        return service.create(request);
    }

    @PostMapping("/{id}/test")
    public Map<String, Boolean> testConnection(@PathVariable Long id) {
        boolean success = service.testConnection(id);
        return Map.of("success", success);
    }

    @GetMapping
    public List<DataSource> list() {
        return service.listAll();
    }

    @GetMapping("/{id}")
    public DataSource getById(@PathVariable Long id) {
        return service.getById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
    }

    @PutMapping("/{id}")
    public DataSource update(@PathVariable Long id, @Valid @RequestBody CreateDataSourceRequest request) {
        return service.update(id, request);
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
