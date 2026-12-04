package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

var (
	usageMarker = []byte(`"usage"`)
	modelMarker = []byte(`"model"`)
)

// ParsedChatRequest extracts only "model" and "stream" without allocating copies
// of giant messages/tools arrays. Top-level map decoding happens lazily ONLY if
// the wire model differs from the requested model.
type ParsedChatRequest struct {
	raw            []byte
	RequestedModel string
	origModelRaw   string
	Stream         bool
}

type chatMeta struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

func ParseChatRequest(raw []byte, defaultModel string) (*ParsedChatRequest, error) {
	var meta chatMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, fmt.Errorf("request body is not valid JSON")
	}

	origModel := strings.TrimSpace(meta.Model)
	requested := origModel
	if requested == "" {
		requested = defaultModel
	}

	return &ParsedChatRequest{
		raw:            raw,
		RequestedModel: requested,
		origModelRaw:   origModel,
		Stream:         meta.Stream,
	}, nil
}

// BodyWithModel returns the JSON request body with "model" set to wireModel.
// Fast path: if the original request already had the exact same wireModel, returns raw bytes
// with ZERO allocations and ZERO re-serialization.
func (p *ParsedChatRequest) BodyWithModel(wireModel string) ([]byte, error) {
	if p.origModelRaw == wireModel && wireModel != "" {
		return p.raw, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(p.raw, &top); err != nil || top == nil {
		return nil, fmt.Errorf("request body is not valid JSON object")
	}
	quoted, err := json.Marshal(wireModel)
	if err != nil {
		return nil, err
	}
	top["model"] = json.RawMessage(quoted)
	return json.Marshal(top)
}

type usageObj struct {
	TotalTokens      float64 `json:"total_tokens"`
	PromptTokens     float64 `json:"prompt_tokens"`
	CompletionTokens float64 `json:"completion_tokens"`
}

func extractUsageFromRaw(raw json.RawMessage) int64 {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0
	}
	var u usageObj
	if err := json.Unmarshal(raw, &u); err != nil {
		return 0
	}
	total := int64(u.TotalTokens)
	if total <= 0 {
		total = int64(u.PromptTokens + u.CompletionTokens)
	}
	if total <= 0 {
		return 0
	}
	return total
}

// ProcessJSONResponse parses a non-streaming response AT MOST ONCE, extracting usage
// and rewriting the top-level "model" field only if present and different from requestedModel.
func ProcessJSONResponse(raw []byte, requestedModel string) ([]byte, int64) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil || top == nil {
		return raw, 0
	}

	var usage int64
	if uRaw, ok := top["usage"]; ok {
		usage = extractUsageFromRaw(uRaw)
	}

	mRaw, hasModel := top["model"]
	if !hasModel {
		return raw, usage
	}
	var currentModel string
	if err := json.Unmarshal(mRaw, &currentModel); err == nil && currentModel == requestedModel {
		return raw, usage
	}

	quoted, err := json.Marshal(requestedModel)
	if err != nil {
		return raw, usage
	}
	top["model"] = json.RawMessage(quoted)
	rewritten, err := json.Marshal(top)
	if err != nil {
		return raw, usage
	}
	return rewritten, usage
}

// ProcessSSEPayload handles a single SSE `data:` payload in a single pass.
// Fast path: when there is no "usage" key AND the "model" key is absent or already
// matches requestedModel, zero JSON unmarshal/marshal work is performed!
func ProcessSSEPayload(payload []byte, requestedModel string, exactModelCompact, exactModelSpaced []byte) ([]byte, int64) {
	hasUsage := bytes.Contains(payload, usageMarker)
	hasModel := bytes.Contains(payload, modelMarker)

	if !hasUsage {
		if !hasModel {
			return payload, 0
		}
		if bytes.Contains(payload, exactModelCompact) || bytes.Contains(payload, exactModelSpaced) {
			return payload, 0
		}
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(payload, &top); err != nil || top == nil {
		return payload, 0
	}

	var usage int64
	if hasUsage {
		if uRaw, ok := top["usage"]; ok {
			usage = extractUsageFromRaw(uRaw)
		}
	}

	mRaw, ok := top["model"]
	if !ok {
		return payload, usage
	}
	var currentModel string
	if err := json.Unmarshal(mRaw, &currentModel); err == nil && currentModel == requestedModel {
		return payload, usage
	}

	quoted, err := json.Marshal(requestedModel)
	if err != nil {
		return payload, usage
	}
	top["model"] = json.RawMessage(quoted)
	rewritten, err := json.Marshal(top)
	if err != nil {
		return payload, usage
	}
	return rewritten, usage
}

func makeModelFastPatterns(requestedModel string) (compact, spaced []byte) {
	q, err := json.Marshal(requestedModel)
	if err != nil {
		return nil, nil
	}
	compact = append([]byte(`"model":`), q...)
	spaced = append([]byte(`"model": `), q...)
	return compact, spaced
}
