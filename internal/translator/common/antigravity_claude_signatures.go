package common

import (
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/signature"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	log "github.com/sirupsen/logrus"
)

// SanitizeAntigravityClaudeGeminiRequestSignaturesDoc normalizes signature replay in an Antigravity request.
func SanitizeAntigravityClaudeGeminiRequestSignaturesDoc(modelName string, doc *ojson.Doc) bool {
	return SanitizeAntigravityClaudeGeminiRequestSignaturesDocAt(modelName, doc, "request.")
}

// SanitizeAntigravityClaudeGeminiRequestSignaturesDocAt sanitizes replay under prefix.
func SanitizeAntigravityClaudeGeminiRequestSignaturesDocAt(modelName string, doc *ojson.Doc, prefix string) bool {
	if doc == nil {
		return false
	}
	contentsPath := prefix + "contents"
	signature.SanitizeGeminiSystemInstructionDoc(doc, contentsPath)
	contents := doc.Get(contentsPath)
	if !contents.IsArray() {
		return false
	}

	contentsArray := contents.Array()
	changed := false
	droppedModelSinceLastKept := false
	hasDroppedModelBoundary := false
	rewrittenContents := make([][]byte, 0, len(contentsArray))
	mergeBefore := make([]bool, 0, len(contentsArray))
	appendKeptContent := func(raw []byte) {
		rewrittenContents = append(rewrittenContents, raw)
		mergeBefore = append(mergeBefore, droppedModelSinceLastKept)
		if droppedModelSinceLastKept {
			hasDroppedModelBoundary = true
			droppedModelSinceLastKept = false
		}
	}

	for contentIndex, content := range contentsArray {
		parts := content.Get("parts")
		if !parts.IsArray() {
			appendKeptContent([]byte(content.Raw))
			continue
		}

		isModelTurn := content.Get("role").String() == "model"
		partsArray := parts.Array()
		contentChanged := false
		rewrittenParts := make([][]byte, 0, len(partsArray))

		for partIndex, partResult := range partsArray {
			var part map[string]any
			decoder := json.NewDecoder(strings.NewReader(partResult.Raw))
			decoder.UseNumber()
			if err := decoder.Decode(&part); err != nil {
				rewrittenParts = append(rewrittenParts, []byte(partResult.Raw))
				continue
			}

			rawSignature, hasStringSignature := antigravityClaudeGeminiPartThoughtSignature(part)
			rawSigScan := scanAntigravityClaudeGeminiPartThoughtSignatureKeysInRaw(partResult.Raw)
			hasSignatureKey := hasStringSignature || antigravityClaudeGeminiPartHasThoughtSignatureKey(part) || rawSigScan.hasAny()

			if hasFunctionResponsePart(part) {
				if hasSignatureKey {
					changed = true
					contentChanged = true
					logAntigravityClaudeGeminiSignatureSanitize(modelName, "drop_signature", "functionResponse parts cannot replay Claude thinking signatures", contentIndex, partIndex, rawSignature)
					partDoc := stripAntigravityClaudeGeminiPartThoughtSignatureFields(part)
					rewrittenParts = append(rewrittenParts, partDoc.Bytes())
				} else {
					rewrittenParts = append(rewrittenParts, []byte(partResult.Raw))
				}
				continue
			}

			if !isModelTurn {
				if hasSignatureKey {
					changed = true
					contentChanged = true
					logAntigravityClaudeGeminiSignatureSanitize(modelName, "drop_signature", "non-model parts cannot replay Claude thinking signatures", contentIndex, partIndex, rawSignature)
					partDoc := stripAntigravityClaudeGeminiPartThoughtSignatureFields(part)
					rewrittenParts = append(rewrittenParts, partDoc.Bytes())
				} else {
					rewrittenParts = append(rewrittenParts, []byte(partResult.Raw))
				}
				continue
			}

			if part["thought"] == true {
				normalized, compatible := signature.CompatibleAntigravityClaudeThinkingSignature(rawSignature)
				if !compatible {
					changed = true
					contentChanged = true
					logAntigravityClaudeGeminiSignatureSanitize(modelName, "drop_thinking_block", "missing_or_incompatible_signature", contentIndex, partIndex, rawSignature)
					continue
				}
				text, _ := part["text"].(string)
				if strings.TrimSpace(text) == "" {
					changed = true
					contentChanged = true
					logAntigravityClaudeGeminiSignatureSanitize(modelName, "drop_thinking_block", "empty_thinking_text", contentIndex, partIndex, rawSignature)
					continue
				}
				canonicalVal, hasCanonicalString := stringAtPath(part, "thoughtSignature")
				hadNonCanonical := rawSigScan.hasNonCanonical ||
					rawSigScan.canonicalCount != 1 ||
					!hasCanonicalString ||
					canonicalVal != normalized
				if normalized != rawSignature || hadNonCanonical {
					changed = true
					contentChanged = true
					logAntigravityClaudeGeminiSignatureSanitize(modelName, "normalize_signature", "compatible_claude_signature", contentIndex, partIndex, rawSignature)
					partDoc := stripAntigravityClaudeGeminiPartThoughtSignatureFields(part)
					_ = partDoc.Set("thoughtSignature", normalized)
					rewrittenParts = append(rewrittenParts, partDoc.Bytes())
				} else {
					rewrittenParts = append(rewrittenParts, []byte(partResult.Raw))
				}
				continue
			}

			if hasSignatureKey {
				changed = true
				contentChanged = true
				logAntigravityClaudeGeminiSignatureSanitize(modelName, "drop_signature", "non-thinking parts should not carry Claude thinking signatures", contentIndex, partIndex, rawSignature)
				partDoc := stripAntigravityClaudeGeminiPartThoughtSignatureFields(part)
				rewrittenParts = append(rewrittenParts, partDoc.Bytes())
			} else {
				rewrittenParts = append(rewrittenParts, []byte(partResult.Raw))
			}
		}

		if len(rewrittenParts) == 0 {
			changed = true
			if isModelTurn || antigravityClaudeContentRole(content) == "model" {
				droppedModelSinceLastKept = true
			}
			continue
		}
		if contentChanged || len(rewrittenParts) != len(partsArray) {
			contentDoc := ojson.NewDocString(content.Raw)
			_ = contentDoc.SetRawBytes("parts", JoinRawArray(rewrittenParts))
			appendKeptContent(contentDoc.Bytes())
		} else {
			appendKeptContent([]byte(content.Raw))
		}
	}

	if !changed {
		return false
	}
	if hasDroppedModelBoundary {
		rewrittenContents = mergeAdjacentAntigravityClaudeUserContents(rewrittenContents, mergeBefore)
	}
	return doc.SetRawBytes(contentsPath, JoinRawArray(rewrittenContents)) == nil
}

func antigravityClaudeContentRole(content ojson.Result) string {
	if !content.IsObject() {
		return ""
	}
	role := ""
	content.ForEach(func(key, val ojson.Result) bool {
		if key.Str == "role" {
			if val.Type == ojson.String {
				role = strings.ToLower(strings.TrimSpace(val.String()))
			} else {
				role = ""
			}
		}
		return true
	})
	return role
}

func antigravityClaudeContentLastParts(content ojson.Result) (parts ojson.Result, count int) {
	if !content.IsObject() {
		return ojson.Result{}, 0
	}
	content.ForEach(func(key, val ojson.Result) bool {
		if key.Str == "parts" {
			count++
			parts = val
		}
		return true
	})
	return parts, count
}

func deleteAllAntigravityKeyOccurrencesDoc(doc *ojson.Doc, path string) {
	if doc == nil || path == "" {
		return
	}
	for doc.Get(path).Exists() {
		beforeLen := doc.Len()
		if errDel := doc.Delete(path); errDel != nil || doc.Len() >= beforeLen {
			break
		}
	}
}

func isRecognizableAntigravityGeminiPartObject(part ojson.Result) bool {
	if !part.IsObject() {
		return false
	}
	recognized := false
	part.ForEach(func(key, val ojson.Result) bool {
		switch key.Str {
		case "text":
			if val.Type == ojson.String {
				recognized = true
				return false
			}
		case "inlineData", "inline_data",
			"fileData", "file_data",
			"functionCall", "function_call",
			"functionResponse", "function_response",
			"executableCode", "executable_code",
			"codeExecutionResult", "code_execution_result",
			"videoMetadata", "video_metadata":
			if val.IsObject() {
				recognized = true
				return false
			}
		}
		return true
	})
	return recognized
}

func extractAntigravityClaudeUserTurnParts(content ojson.Result) (parts [][]byte, partsCount int, partsIsArr bool, mergeable bool) {
	lastParts, count := antigravityClaudeContentLastParts(content)
	if count == 0 || lastParts.Type == ojson.Null {
		return nil, count, false, true
	}
	if lastParts.IsArray() {
		var extracted [][]byte
		lastParts.ForEach(func(_, part ojson.Result) bool {
			if raw := strings.TrimSpace(part.Raw); raw != "" {
				extracted = append(extracted, []byte(raw))
			}
			return true
		})
		return extracted, count, true, true
	}
	if isRecognizableAntigravityGeminiPartObject(lastParts) {
		if raw := strings.TrimSpace(lastParts.Raw); raw != "" {
			return [][]byte{[]byte(raw)}, count, false, true
		}
	}
	return nil, count, false, false
}

// mergeAdjacentAntigravityClaudeUserContents merges consecutive user turns only
// across boundaries where an intervening emptied model turn was dropped
// (mergeBefore[k] == true), preserving original part order and leaving
// pre-existing user boundaries or non-losslessly-mergeable turns untouched.
func mergeAdjacentAntigravityClaudeUserContents(contents [][]byte, mergeBefore []bool) [][]byte {
	n := len(contents)
	if n < 2 || len(mergeBefore) != n {
		return contents
	}

	type parsedUserTurn struct {
		isMergeableUser bool
		parts           [][]byte
		partsCount      int
		partsIsArr      bool
	}
	turns := make([]parsedUserTurn, n)
	hasMergeableBoundary := false
	for i, raw := range contents {
		parsed := util.ParseGJSONBytesNoCopy(raw)
		if antigravityClaudeContentRole(parsed) == "user" {
			parts, partsCount, partsIsArr, mergeable := extractAntigravityClaudeUserTurnParts(parsed)
			if mergeable {
				turns[i] = parsedUserTurn{
					isMergeableUser: true,
					parts:           parts,
					partsCount:      partsCount,
					partsIsArr:      partsIsArr,
				}
				if i > 0 && mergeBefore[i] && turns[i-1].isMergeableUser {
					hasMergeableBoundary = true
				}
			}
		}
	}
	if !hasMergeableBoundary {
		return contents
	}

	merged := make([][]byte, 0, n)
	for i := 0; i < n; {
		if !turns[i].isMergeableUser {
			merged = append(merged, contents[i])
			i++
			continue
		}
		j := i + 1
		for j < n && turns[j].isMergeableUser && mergeBefore[j] {
			j++
		}
		if j-i < 2 {
			merged = append(merged, contents[i])
			i = j
			continue
		}

		totalParts := 0
		for k := i; k < j; k++ {
			totalParts += len(turns[k].parts)
		}
		combinedParts := make([][]byte, 0, totalParts)
		for k := i; k < j; k++ {
			combinedParts = append(combinedParts, turns[k].parts...)
		}

		if turns[i].partsIsArr || len(combinedParts) > 0 {
			turnDoc := ojson.NewDoc(contents[i])
			if turns[i].partsCount > 1 || !turns[i].partsIsArr {
				deleteAllAntigravityKeyOccurrencesDoc(turnDoc, "parts")
			}
			if errSet := turnDoc.SetRawBytes("parts", JoinRawArray(combinedParts)); errSet == nil {
				merged = append(merged, turnDoc.Bytes())
			} else {
				merged = append(merged, contents[i:j]...)
			}
		} else {
			merged = append(merged, contents[i])
		}
		i = j
	}
	return merged
}

var antigravityClaudeGeminiThoughtSignaturePaths = [][]string{
	{"thoughtSignature"},
	{"thought_signature"},
	{"functionCall", "thoughtSignature"},
	{"functionCall", "thought_signature"},
	{"function_call", "thoughtSignature"},
	{"function_call", "thought_signature"},
	{"functionResponse", "thoughtSignature"},
	{"functionResponse", "thought_signature"},
	{"function_response", "thoughtSignature"},
	{"function_response", "thought_signature"},
	{"extra_content", "google", "thought_signature"},
	{"extra_content", "google", "thoughtSignature"},
}

type antigravityClaudeGeminiRawSignatureScan struct {
	canonicalCount  int
	hasNonCanonical bool
}

func (s antigravityClaudeGeminiRawSignatureScan) hasAny() bool {
	return s.canonicalCount > 0 || s.hasNonCanonical
}

type antigravityRawJSONFrame struct {
	isObject  bool
	expectKey bool
	key       string
}

func matchAntigravityClaudeGeminiSignatureStack(stack []antigravityRawJSONFrame) (bool, bool) {
	for _, frame := range stack {
		if !frame.isObject {
			return false, false
		}
	}
	for pathIdx, path := range antigravityClaudeGeminiThoughtSignaturePaths {
		if len(path) != len(stack) {
			continue
		}
		matched := true
		for i, key := range path {
			if stack[i].key != key {
				matched = false
				break
			}
		}
		if matched {
			return pathIdx == 0, pathIdx > 0
		}
	}
	return false, false
}

func scanAntigravityClaudeGeminiPartThoughtSignatureKeysInRaw(raw string) antigravityClaudeGeminiRawSignatureScan {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var stack []antigravityRawJSONFrame
	var scan antigravityClaudeGeminiRawSignatureScan

	for {
		t, errTok := dec.Token()
		if errTok != nil {
			break
		}

		switch v := t.(type) {
		case json.Delim:
			switch v {
			case '{':
				stack = append(stack, antigravityRawJSONFrame{isObject: true, expectKey: true})
			case '[':
				stack = append(stack, antigravityRawJSONFrame{isObject: false})
			case '}', ']':
				if len(stack) > 0 {
					stack = stack[:len(stack)-1]
				}
				if len(stack) > 0 && stack[len(stack)-1].isObject {
					stack[len(stack)-1].expectKey = true
					stack[len(stack)-1].key = ""
				}
			}
		case string:
			if len(stack) > 0 && stack[len(stack)-1].isObject {
				if stack[len(stack)-1].expectKey {
					stack[len(stack)-1].key = v
					stack[len(stack)-1].expectKey = false
					if isCanonical, isNonCanonical := matchAntigravityClaudeGeminiSignatureStack(stack); isCanonical {
						scan.canonicalCount++
					} else if isNonCanonical {
						scan.hasNonCanonical = true
					}
				} else {
					stack[len(stack)-1].expectKey = true
					stack[len(stack)-1].key = ""
				}
			}
		default:
			if len(stack) > 0 && stack[len(stack)-1].isObject {
				stack[len(stack)-1].expectKey = true
				stack[len(stack)-1].key = ""
			}
		}
	}
	return scan
}

func antigravityClaudeGeminiPartHasThoughtSignatureKey(part map[string]any) bool {
	for _, path := range antigravityClaudeGeminiThoughtSignaturePaths {
		if hasKeyAtPath(part, path...) {
			return true
		}
	}
	return false
}

func hasKeyAtPath(value map[string]any, path ...string) bool {
	var current any = value
	for _, key := range path {
		m, ok := current.(map[string]any)
		if !ok {
			return false
		}
		if _, exists := m[key]; !exists {
			return false
		}
		current = m[key]
	}
	return true
}

func antigravityClaudeGeminiPartThoughtSignature(part map[string]any) (string, bool) {
	var fallback string
	var hasFallback bool
	for _, path := range antigravityClaudeGeminiThoughtSignaturePaths {
		if value, ok := stringAtPath(part, path...); ok {
			if strings.TrimSpace(value) != "" {
				return value, true
			}
			if !hasFallback {
				fallback = value
				hasFallback = true
			}
		}
	}
	return fallback, hasFallback
}

func stripAntigravityClaudeGeminiPartThoughtSignatureFields(part map[string]any) *ojson.Doc {
	// Re-encode the decoded object so duplicate keys resolve to their last value.
	raw, _ := json.Marshal(part)
	doc := ojson.NewDoc(raw)
	for _, path := range antigravityClaudeGeminiThoughtSignaturePaths {
		if hasKeyAtPath(part, path...) {
			_ = doc.Delete(strings.Join(path, "."))
		}
	}
	if google := doc.Get("extra_content.google"); google.IsObject() && len(google.Map()) == 0 {
		_ = doc.Delete("extra_content.google")
	}
	if extraContent := doc.Get("extra_content"); extraContent.IsObject() && len(extraContent.Map()) == 0 {
		_ = doc.Delete("extra_content")
	}
	return doc
}

func hasFunctionResponsePart(part map[string]any) bool {
	if _, ok := part["functionResponse"]; ok {
		return true
	}
	_, ok := part["function_response"]
	return ok
}

func stringAtPath(value map[string]any, path ...string) (string, bool) {
	var current any = value
	for _, key := range path {
		m, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		current, ok = m[key]
		if !ok {
			return "", false
		}
	}
	s, ok := current.(string)
	return s, ok
}

func logAntigravityClaudeGeminiSignatureSanitize(modelName, action, reason string, contentIndex, partIndex int, rawSignature string) {
	fields := log.Fields{
		"component":         "signature_sanitizer",
		"translator":        "antigravity_gemini",
		"target_provider":   string(signature.SignatureProviderClaude),
		"action":            action,
		"reason":            reason,
		"model":             modelName,
		"content_index":     contentIndex,
		"part_index":        partIndex,
		"has_signature":     strings.TrimSpace(rawSignature) != "",
		"signature_length":  len(strings.TrimSpace(rawSignature)),
		"detected_provider": string(signature.DetectSignatureProviderForBlock(rawSignature, signature.SignatureBlockKindClaudeThinking)),
	}
	log.WithFields(fields).Debug("antigravity gemini translator: sanitized Claude target thoughtSignature before upstream")
}
