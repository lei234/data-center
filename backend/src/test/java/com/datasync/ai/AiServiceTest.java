package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import com.datasync.ai.prompt.AnalysisPromptBuilder;
import com.datasync.datasource.dto.ColumnInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class AiServiceTest {

    @Mock
    private AnalysisPromptBuilder promptBuilder;

    @InjectMocks
    private AiService aiService;

    @Test
    void getDefaultResultOnFailure() {
        ColumnInfo colInfo = new ColumnInfo(
            "public", "users", List.of(), List.of(), List.of(), 0
        );
        var request = new TableAnalyzeRequest("public", "users", colInfo, "MYSQL");

        TableAnalysisResult result = aiService.analyze(request);

        assertNotNull(result);
        assertEquals("users", result.tableName());
        assertEquals(3, result.kafka().partitions());
        assertEquals("fact", result.model().type());
    }
}
