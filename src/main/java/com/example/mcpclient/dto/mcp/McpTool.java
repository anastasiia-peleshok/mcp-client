package com.example.mcpclient.dto.mcp;

import lombok.Data;
import java.util.List;
import java.util.Map;

@Data
public class McpTool {
    private String name;
    private String description;
    private Object inputSchema;
} 