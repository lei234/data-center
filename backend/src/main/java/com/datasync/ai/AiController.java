package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/ai")
public class AiController {

    private final AiService aiService;

    public AiController(AiService aiService) {
        this.aiService = aiService;
    }

    @PostMapping("/analyze")
    public TableAnalysisResult analyze(@RequestBody TableAnalyzeRequest request) {
        return aiService.analyze(request);
    }

    @PostMapping("/batch-analyze")
    public List<TableAnalysisResult> batchAnalyze(@RequestBody List<TableAnalyzeRequest> requests) {
        return aiService.batchAnalyze(requests);
    }
}
