package driver

import (
	"context"
	"testing"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	apiv2 "github.com/kubeflow/pipelines/backend/api/v2/go_client"
	"github.com/kubeflow/pipelines/backend/src/v2/component"
	"github.com/kubeflow/pipelines/backend/src/v2/driver/resolver"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

// runImporter runs the importer launcher for taskName the way launcher-v2
// does and returns the importer task it recorded.
func (tc *TestContext) runImporter(taskName string, parentTask *apiv2.PipelineTask, iterationIndex *int64) (*apiv2.PipelineTask, error) {
	t := tc.T
	tc.RefreshRun()
	require.NoError(t, tc.Push(taskName))
	defer tc.ExitDag()

	deploymentJSON, err := protojson.Marshal(tc.PipelineSpec.GetDeploymentSpec())
	require.NoError(t, err)
	deployment := &pipelinespec.PipelineDeploymentConfig{}
	require.NoError(t, protojson.Unmarshal(deploymentJSON, deployment))
	specJSON, err := protojson.Marshal(tc.PipelineSpec)
	require.NoError(t, err)
	pipelineSpec := &structpb.Struct{}
	require.NoError(t, protojson.Unmarshal(specJSON, pipelineSpec))

	componentSpec := tc.GetLast().GetComponentSpec()
	opts := &component.LauncherV2Options{
		Namespace:      TestNamespace,
		PodName:        taskName + "-pod",
		PodUID:         taskName + "-uid",
		PipelineName:   TestPipelineName,
		ComponentSpec:  componentSpec,
		ImporterSpec:   deployment.GetExecutors()[componentSpec.GetExecutorLabel()].GetImporter(),
		TaskSpec:       tc.GetLast().GetTaskSpec(),
		ScopePath:      tc.ScopePath,
		PipelineSpec:   pipelineSpec,
		Run:            tc.Run,
		ParentTask:     parentTask,
		IterationIndex: iterationIndex,
	}
	resolverOpts := tc.setupDagOptions(parentTask, tc.GetLast().GetTaskSpec(), nil)
	if iterationIndex != nil {
		resolverOpts.IterationIndex = int(*iterationIndex)
	}
	opts.ResolveImporterSpec = resolver.ImporterSpecResolver(resolverOpts)
	launcher, err := component.NewImporterLauncher(opts, tc.ClientManager)
	require.NoError(t, err)
	executeErr := launcher.Execute(context.Background())

	tc.RefreshRun()
	for _, task := range tc.Run.GetTasks() {
		if task.GetName() == taskName && (iterationIndex == nil || task.GetTypeAttributes().GetIterationIndex() == *iterationIndex) {
			return task, executeErr
		}
	}
	require.Failf(t, "importer task not recorded", "task %s", taskName)
	return nil, executeErr
}

func newImporterInputsContext(t *testing.T) *TestContext {
	tc := NewTestContextWithRootExecuted(t, &pipelinespec.PipelineJob_RuntimeConfig{
		ParameterValues: map[string]*structpb.Value{
			"tag":   structpb.NewStringValue("v2"),
			"count": structpb.NewNumberValue(7),
		},
	}, "test_data/importer_runtime_inputs.yaml")
	execution, _ := tc.RunContainerDriver("make-uri", tc.RootTask, nil, false)
	outputFile := execution.ExecutorInput.GetOutputs().GetParameters()["Output"].GetOutputFile()
	tc.RunLauncher(execution, map[string][]byte{outputFile: []byte("gs://bucket/other.csv")}, true)
	return tc
}

func importedArtifact(t *testing.T, task *apiv2.PipelineTask) *apiv2.Artifact {
	t.Helper()
	require.Len(t, task.GetOutputs().GetArtifacts(), 1)
	require.Len(t, task.GetOutputs().GetArtifacts()[0].GetArtifacts(), 1)
	return task.GetOutputs().GetArtifacts()[0].GetArtifacts()[0]
}

func TestImporterResolvesMetadataInputs(t *testing.T) {
	tc := newImporterInputsContext(t)
	_, err := tc.runImporter("importer", tc.RootTask, nil)
	require.NoError(t, err)

	// The consumer sees the metadata that the importer stored.
	execution, _ := tc.RunContainerDriver("consume", tc.RootTask, nil, true)
	dataset := execution.ExecutorInput.GetInputs().GetArtifacts()["dataset"].GetArtifacts()[0]
	require.Equal(t, "gs://bucket/data.csv", dataset.GetUri())
	require.Equal(t, map[string]any{
		"tag":    "v2",
		"source": "gs://bucket/other.csv",
		"text":   "pre-v2-7",
		"count":  float64(7),
		"nested": map[string]any{"list": []any{"v2", "fixed"}},
		"v2":     "key",
	}, dataset.GetMetadata().AsMap())
}

func TestImporterResolvesURIFromSiblingTask(t *testing.T) {
	tc := newImporterInputsContext(t)
	task, err := tc.runImporter("importer-2", tc.RootTask, nil)
	require.NoError(t, err)
	require.Equal(t, apiv2.PipelineTask_SUCCEEDED, task.GetState())
	require.Equal(t, "gs://bucket/other.csv", importedArtifact(t, task).GetUri())
}

func TestImporterResolvesLoopInputs(t *testing.T) {
	tc := newImporterInputsContext(t)
	_, loop := tc.RunDagDriver("for-loop-2", tc.RootTask)
	for index, uri := range []string{"gs://bucket/a.csv", "gs://bucket/b.csv"} {
		iterationIndex := int64(index)
		task, err := tc.runImporter("importer-3", loop, &iterationIndex)
		require.NoError(t, err)
		artifact := importedArtifact(t, task)
		require.Equal(t, uri, artifact.GetUri())
		require.Equal(t, "v2", artifact.GetMetadata()["tag"].GetStringValue())
	}
}

func TestImporterRecordsInputResolutionFailure(t *testing.T) {
	tc := NewTestContextWithRootExecuted(t, &pipelinespec.PipelineJob_RuntimeConfig{}, "test_data/importer_runtime_inputs.yaml")
	// make-uri has not run, so its output cannot be resolved.
	task, err := tc.runImporter("importer-2", tc.RootTask, nil)
	require.ErrorContains(t, err, "make-uri")
	require.Equal(t, apiv2.PipelineTask_FAILED, task.GetState())
	require.Contains(t, task.GetStatusMetadata().GetMessage(), "make-uri")
}
