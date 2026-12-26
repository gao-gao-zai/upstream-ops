package channel

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
)

// A transport success alone cannot establish model availability. Keep usage
// even for malformed responses, but never expose their bodies to health logs.
func consumeDemandProbe(body io.Reader, stream bool, format string, started time.Time, result *connector.HealthProbeResult, secret string) error {
	reader := &io.LimitedReader{R: body, N: healthProbeResponseLimit + 1}
	var output, complete, invalid, failed bool
	accept := func(data string) {
		if stream && data == "[DONE]" {
			if format == connector.HealthProbeAPIFormatOpenAIChat && output {
				complete = true
			}
			return
		}
		var event map[string]any
		if json.Unmarshal([]byte(data), &event) != nil || event == nil {
			invalid = true
			return
		}
		consumeHealthProbeObject(event, format, started, result, secret)
		kind := stringValue(event["type"])
		response, _ := event["response"].(map[string]any)
		if event["error"] != nil || response["error"] != nil || kind == "error" || kind == "response.failed" ||
			kind == "response.incomplete" || kind == "response.cancelled" || event["status"] == "failed" || response["status"] == "failed" {
			failed = true
		}
		var text string
		switch format {
		case connector.HealthProbeAPIFormatOpenAIChat:
			finish := nestedArrayString(event, "choices", "", "finish_reason")
			if finish != "" && finish != "stop" && finish != "length" {
				invalid = true
			}
			if stream {
				text = nestedArrayString(event, "choices", "delta", "content")
			} else {
				text = nestedArrayString(event, "choices", "message", "content")
				complete = finish != ""
			}
		case connector.HealthProbeAPIFormatOpenAIResponses:
			if stream && kind == "response.output_text.delta" {
				text = stringValue(event["delta"])
			}
			if !stream || kind == "response.completed" {
				if !stream {
					response = event
				}
				complete = response != nil && (response["status"] == "completed" || (stream && response["status"] == nil))
				text = demandResponseText(response)
			}
		case connector.HealthProbeAPIFormatAnthropicMessages:
			if stream {
				if kind == "content_block_delta" && nestedString(event, "delta", "type") == "text_delta" {
					text = nestedString(event, "delta", "text")
				}
				if kind == "message_stop" {
					complete = true
				}
			} else {
				text = demandContentText(event, "text")
				stop := stringValue(event["stop_reason"])
				complete = stop == "end_turn" || stop == "max_tokens" || stop == "stop_sequence"
			}
		}
		if strings.TrimSpace(text) != "" {
			markProbeFirstToken(result, started, text)
			output = true
		}
	}
	if stream {
		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 4096), 256*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if data, ok := strings.CutPrefix(line, "data:"); ok {
				accept(strings.TrimSpace(data))
			} else if line == "event: error" || line == "event:error" {
				failed = true
			}
		}
		if err := scanner.Err(); err != nil {
			return err
		}
	} else {
		data, err := io.ReadAll(reader)
		if err != nil {
			return err
		}
		accept(string(data))
	}
	if failed {
		return errors.New("按需补测收到模型错误")
	}
	if invalid || !complete || !output || reader.N == 0 {
		result.FailureOrigin = "probe_unavailable"
		return errors.New("按需补测未收到可核验的完整模型输出")
	}
	return nil
}

func demandResponseText(response map[string]any) string {
	items, _ := response["output"].([]any)
	for _, item := range items {
		message, _ := item.(map[string]any)
		if message["type"] == "message" && message["role"] == "assistant" {
			if text := demandContentText(message, "output_text"); text != "" {
				return text
			}
		}
	}
	return ""
}

func demandContentText(message map[string]any, kind string) string {
	items, _ := message["content"].([]any)
	for _, item := range items {
		part, _ := item.(map[string]any)
		if part["type"] == kind && strings.TrimSpace(stringValue(part["text"])) != "" {
			return stringValue(part["text"])
		}
	}
	return ""
}
