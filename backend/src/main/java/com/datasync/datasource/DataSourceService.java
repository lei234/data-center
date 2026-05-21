package com.datasync.datasource;

import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.datasource.dto.TableInfo;
import com.datasync.infra.CryptoUtil;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class DataSourceService {

    private final DataSourceRepository repository;
    private final CryptoUtil cryptoUtil;

    public DataSourceService(DataSourceRepository repository, CryptoUtil cryptoUtil) {
        this.repository = repository;
        this.cryptoUtil = cryptoUtil;
    }

    public List<DataSource> listAll() {
        return repository.findAll();
    }

    public Optional<DataSource> getById(Long id) {
        return repository.findById(id);
    }

    @Transactional
    public DataSource create(CreateDataSourceRequest request) {
        DataSource ds = new DataSource();
        ds.setName(request.name());
        ds.setType(request.type());
        ds.setJdbcUrl(request.jdbcUrl());
        ds.setUsername(request.username());
        ds.setPasswordEncrypted(cryptoUtil.encrypt(request.password()));
        ds.setDescription(request.description());
        return repository.save(ds);
    }

    @Transactional
    public DataSource update(Long id, CreateDataSourceRequest request) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        ds.setName(request.name());
        ds.setType(request.type());
        ds.setJdbcUrl(request.jdbcUrl());
        ds.setUsername(request.username());
        ds.setPasswordEncrypted(cryptoUtil.encrypt(request.password()));
        ds.setDescription(request.description());
        return repository.save(ds);
    }

    @Transactional
    public void delete(Long id) {
        if (!repository.existsById(id)) {
            throw new IllegalArgumentException("DataSource not found: " + id);
        }
        repository.deleteById(id);
    }

    public boolean testConnection(CreateDataSourceRequest request) {
        try (Connection conn = createConnection(
                request.jdbcUrl(), request.username(), request.password())) {
            return conn.isValid(5);
        } catch (Exception e) {
            return false;
        }
    }

    public boolean testConnection(Long id) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        try (Connection conn = createConnection(
                ds.getJdbcUrl(), ds.getUsername(), cryptoUtil.decrypt(ds.getPasswordEncrypted()))) {
            return conn.isValid(5);
        } catch (Exception e) {
            return false;
        }
    }

    public List<TableInfo> listTables(Long id) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        return fetchTables(ds);
    }

    public ColumnInfo getTableSchema(Long id, String schemaName, String tableName) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        return fetchTableSchema(ds, schemaName, tableName);
    }

    private Connection createConnection(String jdbcUrl, String username, String password) throws SQLException {
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    private List<TableInfo> fetchTables(DataSource ds) {
        String password = cryptoUtil.decrypt(ds.getPasswordEncrypted());
        List<TableInfo> tables = new ArrayList<>();
        try (Connection conn = createConnection(ds.getJdbcUrl(), ds.getUsername(), password)) {
            DatabaseMetaData meta = conn.getMetaData();
            ResultSet rs = meta.getTables(conn.getCatalog(), null, null, new String[]{"TABLE"});
            Map<String, Integer> columnCounts = fetchColumnCounts(conn, meta);
            while (rs.next()) {
                String schema = rs.getString("TABLE_SCHEM");
                String tableName = rs.getString("TABLE_NAME");
                String remark = rs.getString("REMARKS");
                int colCount = columnCounts.getOrDefault(tableName, 0);
                long rowCount = getRowCount(conn, schema, tableName);
                tables.add(new TableInfo(schema, tableName, remark, colCount, rowCount));
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch tables: " + e.getMessage(), e);
        }
        return tables;
    }

    private Map<String, Integer> fetchColumnCounts(Connection conn, DatabaseMetaData meta) throws SQLException {
        Map<String, Integer> counts = new java.util.HashMap<>();
        ResultSet rs = meta.getTables(conn.getCatalog(), null, null, new String[]{"TABLE"});
        while (rs.next()) {
            String tableName = rs.getString("TABLE_NAME");
            ResultSet cols = meta.getColumns(conn.getCatalog(), null, tableName, null);
            int count = 0;
            while (cols.next()) count++;
            cols.close();
            counts.put(tableName, count);
        }
        rs.close();
        return counts;
    }

    private long getRowCount(Connection conn, String schema, String table) {
        try {
            String quote = conn.getMetaData().getIdentifierQuoteString();
            if (quote == null || quote.isBlank() || " ".equals(quote)) {
                quote = "";
            }
            String fullName = (schema != null && !schema.isEmpty())
                ? quote + schema + quote + "." + quote + table + quote
                : quote + table + quote;
            String sql = "SELECT COUNT(*) FROM " + fullName;
            try (Statement stmt = conn.createStatement()) {
                stmt.setQueryTimeout(10);
                try (ResultSet rs = stmt.executeQuery(sql)) {
                    if (rs.next()) {
                        return rs.getLong(1);
                    }
                }
            }
        } catch (SQLException e) {
            // COUNT failure should not break table enumeration; return 0 as fallback
        }
        return 0;
    }

    private ColumnInfo fetchTableSchema(DataSource ds, String schemaName, String tableName) {
        String password = cryptoUtil.decrypt(ds.getPasswordEncrypted());
        try (Connection conn = createConnection(ds.getJdbcUrl(), ds.getUsername(), password)) {
            DatabaseMetaData meta = conn.getMetaData();

            List<ColumnInfo.ColumnDetail> columns = new ArrayList<>();
            ResultSet colRs = meta.getColumns(conn.getCatalog(), schemaName, tableName, null);
            while (colRs.next()) {
                columns.add(new ColumnInfo.ColumnDetail(
                    colRs.getString("COLUMN_NAME"),
                    colRs.getString("TYPE_NAME"),
                    colRs.getInt("DATA_TYPE"),
                    colRs.getInt("NULLABLE") == DatabaseMetaData.columnNullable,
                    colRs.getString("REMARKS")
                ));
            }
            colRs.close();

            List<String> pkColumns = new ArrayList<>();
            ResultSet pkRs = meta.getPrimaryKeys(conn.getCatalog(), schemaName, tableName);
            while (pkRs.next()) {
                pkColumns.add(pkRs.getString("COLUMN_NAME"));
            }
            pkRs.close();

            List<ColumnInfo.IndexInfo> indexes = new ArrayList<>();
            ResultSet idxRs = meta.getIndexInfo(conn.getCatalog(), schemaName, tableName, false, false);
            java.util.Map<String, List<String>> idxMap = new java.util.LinkedHashMap<>();
            java.util.Map<String, Boolean> idxUnique = new java.util.LinkedHashMap<>();
            while (idxRs.next()) {
                String idxName = idxRs.getString("INDEX_NAME");
                String colName = idxRs.getString("COLUMN_NAME");
                Boolean nonUnique = idxRs.getBoolean("NON_UNIQUE");
                if (idxName != null) {
                    idxMap.computeIfAbsent(idxName, k -> new ArrayList<>()).add(colName);
                    idxUnique.put(idxName, nonUnique != null && !nonUnique);
                }
            }
            idxRs.close();
            for (var entry : idxMap.entrySet()) {
                indexes.add(new ColumnInfo.IndexInfo(
                    entry.getKey(), entry.getValue(), idxUnique.getOrDefault(entry.getKey(), false)
                ));
            }

            long estimatedRows = getRowCount(conn, schemaName, tableName);
            return new ColumnInfo(schemaName, tableName, columns, pkColumns, indexes, estimatedRows);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch table schema: " + e.getMessage(), e);
        }
    }
}
