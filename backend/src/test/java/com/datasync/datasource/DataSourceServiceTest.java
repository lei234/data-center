package com.datasync.datasource;

import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.infra.CryptoUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DataSourceServiceTest {

    @Mock
    private DataSourceRepository repository;

    private DataSourceService service;

    @BeforeEach
    void setUp() {
        service = new DataSourceService(repository, new CryptoUtil("test-secret-key-32-bytes-long!!!"));
    }

    @Test
    void createEncryptsPassword() {
        var request = new CreateDataSourceRequest("test-db", DataSourceType.MYSQL,
                "jdbc:mysql://localhost:3306/test", "root", "password123", "test");
        when(repository.save(any(DataSource.class))).thenAnswer(inv -> inv.getArgument(0));

        DataSource result = service.create(request);

        assertNotNull(result);
        assertEquals("test-db", result.getName());
        assertNotEquals("password123", result.getPasswordEncrypted());
    }

    @Test
    void deleteThrowsWhenNotFound() {
        when(repository.existsById(999L)).thenReturn(false);
        assertThrows(IllegalArgumentException.class, () -> service.delete(999L));
    }

    @Test
    void getByIdReturnsWhenFound() {
        DataSource ds = new DataSource();
        ds.setId(1L);
        ds.setName("test");
        when(repository.findById(1L)).thenReturn(Optional.of(ds));

        Optional<DataSource> result = service.getById(1L);

        assertTrue(result.isPresent());
        assertEquals("test", result.get().getName());
    }
}
