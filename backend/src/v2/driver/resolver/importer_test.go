// Copyright 2026 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package resolver

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestSubstituteInputParameters(t *testing.T) {
	list := structpb.NewListValue(&structpb.ListValue{Values: []*structpb.Value{structpb.NewStringValue("a")}})
	inputs := map[string]*structpb.Value{
		"metadata":   structpb.NewStringValue("{{$.inputs.parameters['metadata-2']}}"),
		"metadata-2": structpb.NewNumberValue(3),
		"metadata-3": list,
		"metadata-4": structpb.NewBoolValue(false),
	}
	tests := []struct {
		name     string
		metadata map[string]any
		expected map[string]any
		err      string
	}{
		{
			name:     "constants are unchanged",
			metadata: map[string]any{"text": "a", "number": 1, "none": nil, "bool": true},
			expected: map[string]any{"text": "a", "number": float64(1), "none": nil, "bool": true},
		},
		{
			name: "whole placeholders keep the input type",
			metadata: map[string]any{
				"number": "{{$.inputs.parameters['metadata-2']}}",
				"list":   []any{"{{$.inputs.parameters['metadata-3']}}"},
				"bool":   "{{$.inputs.parameters['metadata-4']}}",
			},
			expected: map[string]any{"number": float64(3), "list": []any{[]any{"a"}}, "bool": false},
		},
		{
			name: "embedded placeholders and keys become text",
			metadata: map[string]any{
				"text":                                  "{{$.inputs.parameters['metadata-2']}}-{{$.inputs.parameters['metadata-3']}}",
				"{{$.inputs.parameters['metadata-2']}}": "key",
			},
			expected: map[string]any{"text": `3-["a"]`, "3": "key"},
		},
		{
			name:     "resolved text is not substituted again",
			metadata: map[string]any{"whole": "{{$.inputs.parameters['metadata']}}", "text": "x{{$.inputs.parameters['metadata']}}"},
			expected: map[string]any{"whole": "{{$.inputs.parameters['metadata-2']}}", "text": "x{{$.inputs.parameters['metadata-2']}}"},
		},
		{
			name:     "input without a value",
			metadata: map[string]any{"text": "{{$.inputs.parameters['missing']}}"},
			err:      `input parameter "missing" has no value`,
		},
		{
			name:     "keys that resolve to the same text",
			metadata: map[string]any{"3": "a", "{{$.inputs.parameters['metadata-2']}}": "b"},
			err:      `more than one key resolves to "3"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metadata, err := structpb.NewStruct(test.metadata)
			require.NoError(t, err)
			resolved, err := substituteInputParameters(structpb.NewStructValue(metadata), inputs)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, resolved.GetStructValue().AsMap())
		})
	}
}
