package com.example.mcpclient.controller;

import com.example.mcpclient.client.StreamingMcpClient;
import com.example.mcpclient.dto.mcp.McpResponse;
import com.example.mcpclient.dto.mcp.UserActionDto;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequiredArgsConstructor
@RequestMapping("/mcp-client")
public class ClientController {
    private final StreamingMcpClient streamingMcpClient;

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<McpResponse> proceedAction(@RequestBody UserActionDto request) {
        return streamingMcpClient.createPrompt(request.getUserAction());
    }

}

