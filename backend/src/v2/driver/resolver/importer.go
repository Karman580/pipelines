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
	"context"
	"fmt"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	"github.com/kubeflow/pipelines/backend/src/common/util"
	"github.com/kubeflow/pipelines/backend/src/v2/driver/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

type importerSpec = pipelinespec.PipelineDeploymentConfig_ImporterSpec

// ImporterSpecResolver returns a function that resolves the runtime inputs of
// the importer task described by opts. The returned spec has a constant
// artifact URI and no input parameter placeholders in its metadata.
func ImporterSpecResolver(opts common.Options) func(context.Context, *importerSpec) (*importerSpec, error) {
	return func(ctx context.Context, spec *importerSpec) (*importerSpec, error) {
		inputs, _, err := ResolveInputs(ctx, opts)
		if err != nil {
			return nil, err
		}
		values := make(map[string]*structpb.Value, len(inputs.Parameters))
		for _, parameter := range inputs.Parameters {
			values[parameter.Key] = parameter.ParameterIO.GetValue()
		}

		resolved := proto.Clone(spec).(*importerSpec)
		if uriInput := spec.GetArtifactUri().GetRuntimeParameter(); uriInput != "" {
			uri := values[uriInput].GetStringValue()
			if uri == "" {
				return nil, fmt.Errorf("artifact URI input %q is empty or not a string", uriInput)
			}
			resolved.ArtifactUri = &pipelinespec.ValueOrRuntimeParameter{
				Value: &pipelinespec.ValueOrRuntimeParameter_Constant{Constant: structpb.NewStringValue(uri)},
			}
		}
		if spec.GetMetadata() != nil {
			metadata, err := substituteInputParameters(structpb.NewStructValue(spec.GetMetadata()), values)
			if err != nil {
				return nil, fmt.Errorf("resolving importer metadata: %w", err)
			}
			resolved.Metadata = metadata.GetStructValue()
		}
		return resolved, nil
	}
}

// substituteInputParameters returns value with the input parameter
// placeholders in its strings and struct keys replaced at any depth. A string
// that is exactly one placeholder takes the input's typed value.
func substituteInputParameters(value *structpb.Value, inputs map[string]*structpb.Value) (*structpb.Value, error) {
	lookup := func(name string) (*structpb.Value, error) {
		input, ok := inputs[name]
		if !ok {
			return nil, fmt.Errorf("input parameter %q has no value", name)
		}
		return input, nil
	}
	substituteText := func(text string) (string, error) {
		return common.ReplaceInputParameters(text, func(name string) (string, error) {
			input, err := lookup(name)
			if err != nil {
				return "", err
			}
			return util.PBValueToText(input)
		})
	}

	switch kind := value.GetKind().(type) {
	case *structpb.Value_StringValue:
		if isMatch, _, name := common.ParsePipelineParam(kind.StringValue); isMatch && kind.StringValue == "{{$.inputs.parameters['"+name+"']}}" {
			return lookup(name)
		}
		text, err := substituteText(kind.StringValue)
		if err != nil {
			return nil, err
		}
		return structpb.NewStringValue(text), nil
	case *structpb.Value_ListValue:
		elements := make([]*structpb.Value, len(kind.ListValue.GetValues()))
		for i, element := range kind.ListValue.GetValues() {
			var err error
			if elements[i], err = substituteInputParameters(element, inputs); err != nil {
				return nil, err
			}
		}
		return structpb.NewListValue(&structpb.ListValue{Values: elements}), nil
	case *structpb.Value_StructValue:
		fields := make(map[string]*structpb.Value, len(kind.StructValue.GetFields()))
		for key, field := range kind.StructValue.GetFields() {
			resolvedKey, err := substituteText(key)
			if err != nil {
				return nil, err
			}
			// Map order is random, so keeping either value would be arbitrary.
			if _, exists := fields[resolvedKey]; exists {
				return nil, fmt.Errorf("more than one key resolves to %q; use distinct keys", resolvedKey)
			}
			if fields[resolvedKey], err = substituteInputParameters(field, inputs); err != nil {
				return nil, err
			}
		}
		return structpb.NewStructValue(&structpb.Struct{Fields: fields}), nil
	}
	return value, nil
}
