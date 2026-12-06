package common_test

import (
	"errors"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/translator/antigravity/gemini"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/translator/common"
)

func TestAntigravityGeminiValidatesMIMEBeforeMovingToolAttachments(t *testing.T) {
	const prefix = `{"contents":[{"role":"model","parts":[{"functionCall":{"name":"read","id":"one"}}]},{"role":"user","parts":[{"functionResponse":{"name":"read","id":"one","response":{"result":"ok"}}},{"inline_data":{"data":"JVBERi0=",`
	for _, mimeType := range []string{"", "Application/Octet-Stream; x=generic"} {
		_, err := gemini.ConvertGeminiRequestToAntigravity("gemini-3-flash", []byte(prefix+`"mime_type":"`+mimeType+`"}}]}]}`), false)
		var unsupported *common.UnsupportedPartError
		if !errors.As(err, &unsupported) || unsupported.StatusCode() != 400 || !unsupported.IsRequestScoped() {
			t.Fatalf("MIME %q: expected request-scoped HTTP 400, got %v", mimeType, err)
		}
	}
	body, err := gemini.ConvertGeminiRequestToAntigravity("gemini-3-flash", []byte(prefix+`"mime_type":"application/pdf"}}]}]}`), false)
	if err != nil {
		t.Fatal(err)
	}
	part := ojson.GetBytesNoCopy(body, "request.contents.1.parts.0.functionResponse.parts.0.inlineData")
	if part.Get("mimeType").String() != "application/pdf" || part.Get("data").String() != "JVBERi0=" {
		t.Fatalf("the tool result PDF was not preserved: %s", body)
	}
}

func TestAntigravityGeminiRejectsNestedAndSystemOctetStream(t *testing.T) {
	for _, input := range []string{
		`{"contents":[{"parts":[{"function_response":{"parts":[{"file_data":{"mime_type":"application/octet-stream","file_uri":"gs://bucket/file"}}]}}]}]}`,
		`{"system_instruction":{"parts":[{"inlineData":{"mimeType":"application/octet-stream","data":"QUJD"}}]},"contents":[{"parts":[{"text":"hello"}]}]}`,
	} {
		if _, err := gemini.ConvertGeminiRequestToAntigravity("gemini-3-flash", []byte(input), false); err == nil {
			t.Fatalf("invalid media passed validation: %s", input)
		}
	}
}

func TestValidateAntigravityGeminiMediaIgnoresNullMediaFields(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{
			name:  "null inlineData on text part",
			input: `{"contents":[{"parts":[{"text":"hello","inlineData":null}]}]}`,
		},
		{
			name:  "null inline_data on text part",
			input: `{"contents":[{"parts":[{"text":"hello","inline_data":null}]}]}`,
		},
		{
			name:  "null fileData on text part",
			input: `{"contents":[{"parts":[{"text":"hello","fileData":null}]}]}`,
		},
		{
			name:  "null file_data on text part",
			input: `{"contents":[{"parts":[{"text":"hello","file_data":null}]}]}`,
		},
		{
			name:  "null media inside functionResponse parts",
			input: `{"contents":[{"parts":[{"functionResponse":{"name":"read","response":{"result":"ok"},"parts":[{"text":"ok","inlineData":null,"fileData":null}]}}]}]}`,
		},
		{
			name:  "null systemInstruction with valid text content",
			input: `{"systemInstruction":null,"contents":[{"parts":[{"text":"hello"}]}]}`,
		},
		{
			name:  "null inlineData falls back to valid inline_data",
			input: `{"contents":[{"parts":[{"inlineData":null,"inline_data":{"mime_type":"image/png","data":"iVBORw=="}}]}]}`,
		},
		{
			name:  "null fileData falls back to valid file_data",
			input: `{"contents":[{"parts":[{"fileData":null,"file_data":{"mime_type":"application/pdf","file_uri":"gs://bucket/doc.pdf"}}]}]}`,
		},
		{
			name:  "null systemInstruction falls back to valid system_instruction",
			input: `{"systemInstruction":null,"system_instruction":{"parts":[{"inline_data":{"mime_type":"image/png","data":"iVBORw=="}}]},"contents":[{"parts":[{"text":"hello"}]}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := common.ValidateAntigravityGeminiMedia(ojson.Parse(tc.input)); err != nil {
				t.Fatalf("ValidateAntigravityGeminiMedia(%s) unexpected error: %v", tc.input, err)
			}
			if _, err := gemini.ConvertGeminiRequestToAntigravity("gemini-3-flash", []byte(tc.input), false); err != nil {
				t.Fatalf("ConvertGeminiRequestToAntigravity(%s) unexpected error: %v", tc.input, err)
			}
		})
	}
}

func TestValidateAntigravityGeminiMediaNullCamelDoesNotShadowSnakeCaseValidation(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		wantType string
	}{
		{
			name:     "null inlineData falls back to invalid inline_data",
			input:    `{"contents":[{"parts":[{"inlineData":null,"inline_data":{"mime_type":"application/octet-stream","data":"QUJD"}}]}]}`,
			wantType: "attachment with an octet-stream MIME type",
		},
		{
			name:     "null fileData falls back to invalid file_data",
			input:    `{"contents":[{"parts":[{"fileData":null,"file_data":{"mime_type":"application/octet-stream","file_uri":"gs://bucket/file"}}]}]}`,
			wantType: "attachment with an octet-stream MIME type",
		},
		{
			name:     "null systemInstruction falls back to invalid system_instruction",
			input:    `{"systemInstruction":null,"system_instruction":{"parts":[{"inlineData":{"mimeType":"application/octet-stream","data":"QUJD"}}]},"contents":[{"parts":[{"text":"hello"}]}]}`,
			wantType: "attachment with an octet-stream MIME type",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := common.ValidateAntigravityGeminiMedia(ojson.Parse(tc.input))
			var unsupported *common.UnsupportedPartError
			if !errors.As(err, &unsupported) || unsupported.StatusCode() != 400 || !unsupported.IsRequestScoped() || unsupported.Type != tc.wantType {
				t.Fatalf("ValidateAntigravityGeminiMedia(%s) = %v, want UnsupportedPartError{Type:%q}", tc.input, err, tc.wantType)
			}
			_, errConvert := gemini.ConvertGeminiRequestToAntigravity("gemini-3-flash", []byte(tc.input), false)
			var convertUnsupported *common.UnsupportedPartError
			if !errors.As(errConvert, &convertUnsupported) || convertUnsupported.StatusCode() != 400 || !convertUnsupported.IsRequestScoped() || convertUnsupported.Type != tc.wantType {
				t.Fatalf("ConvertGeminiRequestToAntigravity(%s) = %v, want UnsupportedPartError{Type:%q}", tc.input, errConvert, tc.wantType)
			}
		})
	}
}

func TestNormalizeAntigravityInlineDataPart_RequiresObject(t *testing.T) {
	t.Run("null_inlineData_falls_back_to_inline_data", func(t *testing.T) {
		part := ojson.Parse(`{"inlineData":null,"inline_data":{"mime_type":"image/png","data":"QUJD"}}`)
		got, ok := common.NormalizeAntigravityInlineDataPart(part)
		if !ok {
			t.Fatalf("common.NormalizeAntigravityInlineDataPart() ok = false, want true")
		}
		if mimeType := ojson.GetBytesNoCopy(got, "inlineData.mimeType").String(); mimeType != "image/png" {
			t.Errorf("inlineData.mimeType = %q, want image/png; got=%s", mimeType, got)
		}
		if data := ojson.GetBytesNoCopy(got, "inlineData.data").String(); data != "QUJD" {
			t.Errorf("inlineData.data = %q, want QUJD; got=%s", data, got)
		}
	})

	t.Run("non_object_inlineData_falls_back_to_inline_data", func(t *testing.T) {
		for _, rawVal := range []string{`false`, `"bad"`, `123`, `[]`} {
			part := ojson.Parse(`{"inlineData":` + rawVal + `,"inline_data":{"mime_type":"image/jpeg","data":"WFlZ"}}`)
			got, ok := common.NormalizeAntigravityInlineDataPart(part)
			if !ok {
				t.Fatalf("inlineData=%s: common.NormalizeAntigravityInlineDataPart() ok = false, want true", rawVal)
			}
			if data := ojson.GetBytesNoCopy(got, "inlineData.data").String(); data != "WFlZ" {
				t.Errorf("inlineData=%s: inlineData.data = %q, want WFlZ; got=%s", rawVal, data, got)
			}
		}
	})

	t.Run("null_or_non_object_inline_data_and_part_return_false", func(t *testing.T) {
		cases := []string{
			`{"inline_data":null}`,
			`{"inline_data":"QUJD"}`,
			`{"inlineData":null,"inline_data":null}`,
			`null`,
			`"text"`,
			`[]`,
		}
		for _, raw := range cases {
			if got, ok := common.NormalizeAntigravityInlineDataPart(ojson.Parse(raw)); ok {
				t.Errorf("input %s: ok = true (got=%s), want false", raw, got)
			}
		}
	})

	t.Run("camelCase_object_takes_precedence", func(t *testing.T) {
		part := ojson.Parse(`{"inlineData":{"mimeType":"image/png","data":"CAMEL"},"inline_data":{"mime_type":"image/jpeg","data":"SNAKE"}}`)
		got, ok := common.NormalizeAntigravityInlineDataPart(part)
		if !ok {
			t.Fatalf("common.NormalizeAntigravityInlineDataPart() ok = false, want true")
		}
		if data := ojson.GetBytesNoCopy(got, "inlineData.data").String(); data != "CAMEL" {
			t.Errorf("inlineData.data = %q, want CAMEL; got=%s", data, got)
		}
	})
}
