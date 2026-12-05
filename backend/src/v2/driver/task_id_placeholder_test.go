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

package driver

import (
	"testing"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	apiv2 "github.com/kubeflow/pipelines/backend/api/v2/go_client"
	"github.com/stretchr/testify/require"
)

// dsl.PIPELINE_TASK_ID_PLACEHOLDER must resolve to the ID of the task that
// receives it, not to the ID of the DAG that contains the task.
func TestPipelineTaskIDPlaceholderResolvesToOwnTaskID(t *testing.T) {
	tc := NewTestContextWithRootExecuted(t, &pipelinespec.PipelineJob_RuntimeConfig{}, "test_data/task_id_placeholder.yaml")

	recordedTaskID := func(task *apiv2.PipelineTask) string {
		for _, p := range task.GetInputs().GetParameters() {
			if p.GetParameterKey() == "task_id" {
				return p.GetValue().GetStringValue()
			}
		}
		t.Fatalf("task %q has no recorded task_id input", task.GetName())
		return ""
	}

	for _, name := range []string{"echo", "echo-2"} {
		execution, task := tc.RunContainerDriver(name, tc.RootTask, nil, true)
		got := execution.ExecutorInput.GetInputs().GetParameterValues()["task_id"].GetStringValue()
		require.Equal(t, task.GetTaskId(), got, "executor input of %q, root DAG task is %q", name, tc.RootTask.GetTaskId())
		require.Contains(t, execution.PodSpecPatch, task.GetTaskId())
		require.Equal(t, task.GetTaskId(), recordedTaskID(task), "recorded input of %q", name)
	}

	// A nested pipeline receives the ID of its own DAG task, and its children
	// read that value from the DAG task's recorded inputs.
	_, innerTask := tc.RunDagDriver("inner", tc.RootTask)
	require.Equal(t, innerTask.GetTaskId(), recordedTaskID(innerTask))
	execution, _ := tc.RunContainerDriver("echo", innerTask, nil, true)
	require.Equal(t, innerTask.GetTaskId(), execution.ExecutorInput.GetInputs().GetParameterValues()["task_id"].GetStringValue())
	tc.ExitDag()
}
