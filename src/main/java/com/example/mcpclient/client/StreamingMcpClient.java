package com.example.mcpclient.client;

import com.example.mcpclient.dto.mcp.McpRequest;
import com.example.mcpclient.dto.mcp.McpResponse;
import com.example.mcpclient.dto.mcp.McpTool;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Map;
import java.util.UUID;
@Component
@RequiredArgsConstructor
public class StreamingMcpClient {

    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final OpenAiClient openAiClient;



    public Flux<McpResponse> stream(McpRequest request) {
        return webClient.post()
                .uri("/mcp/stream")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request)
                .retrieve()
                .bodyToFlux(McpResponse.class);
    }
    public Flux<McpTool> getTools(McpRequest request) {
        return webClient.post()
                .uri("/mcp/stream")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request)
                .retrieve()
                .bodyToFlux(McpResponse.class)
                .flatMap(response -> {
                    Map<String, Object> result = (Map<String, Object>) response.getResult();
                    if (result != null && result.containsKey("tools")) {
                        Object toolsObj = result.get("tools");
                        List<McpTool> tools = objectMapper.convertValue(
                                toolsObj,
                                objectMapper.getTypeFactory().constructCollectionType(List.class, McpTool.class));
                        return Flux.fromIterable(tools);
                    }
                    return Flux.empty();
                });
    }
    public Flux<McpResponse> createPrompt(String userQuestion) {
        McpRequest listRequest = new McpRequest();
        listRequest.setId(UUID.randomUUID().toString());
        listRequest.setMethod("tools/list");

        return getTools(listRequest)
                .collectList()
                .doOnSubscribe(s -> System.out.println("Subscribed to getTools"))
                .doOnNext(tools -> System.out.println("Tools received: " + tools.size()))
                .flatMapMany(tools -> {
                    String prompt = buildPrompt(tools, userQuestion);
                    System.out.println("Prompt built:\n" + prompt);
                    return openAiClient.chatCompletion(prompt)
                            .doOnNext(response -> System.out.println("LLM response chunk: " + response))
                            .doOnError(e -> System.err.println("Error from OpenAI: " + e.getMessage()));
                })
                .flatMap(llmResponse -> {
                    try {
                        String json = extractJson(llmResponse);
                        System.out.println("Parsing LLM response to JSON: " + json);
                        McpRequest callRequest = new ObjectMapper().readValue(json, McpRequest.class);
                        return stream(callRequest);
                    } catch (JsonProcessingException e) {
                        return Flux.error(e);
                    }
                })

                .doOnError(e -> System.err.println("Unhandled error: " + e.getMessage()));

    }

    private String buildPrompt(List<McpTool> tools, String userQuestion) {
        StringBuilder sb = new StringBuilder();
        sb.append("Available tools with input schemas:\n");
        for (McpTool tool : tools) {
            sb.append("- ").append(tool.getName()).append(": ").append(tool.getDescription()).append("\n");
            sb.append("  Input schema: ").append(tool.getInputSchema()).append("\n");
        }
        sb.append("\nUser request: ").append(userQuestion).append("\n\n");
        sb.append("Generate a JSON MCP request for a tool call matching the user request.\n");
        sb.append("Make sure to strictly follow the input schema for arguments.\n");
        sb.append("Format:\n{\n  \"method\": \"tools/call\",\n  \"params\": {\n    \"name\": \"<toolName>\",\n    \"arguments\": { ... }\n  }\n}\n");
        return sb.toString();
    }


    private String extractJson(String llmResponse) {
        if (llmResponse == null) return null;
        return llmResponse
                .replaceAll("^```json\\s*", "")
                .replaceAll("\\s*```$", "")
                .trim();
    }
}
