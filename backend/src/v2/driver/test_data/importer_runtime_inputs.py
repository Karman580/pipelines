from kfp import compiler, dsl
from kfp.dsl import Dataset, Input


@dsl.component
def make_uri() -> str:
    return 'gs://bucket/other.csv'


@dsl.component
def consume(dataset: Input[Dataset]):
    print(dataset.uri, dataset.metadata)


@dsl.pipeline(name='importer-runtime-inputs')
def importer_runtime_inputs(tag: str = 'v1', count: int = 1):
    uri_task = make_uri()

    # importer: metadata from pipeline parameters and a task output
    importer_task = dsl.importer(
        artifact_uri='gs://bucket/data.csv',
        artifact_class=Dataset,
        metadata={
            'tag': tag,
            'source': uri_task.output,
            'text': f'pre-{tag}-{count}',
            'count': count,
            'nested': {'list': [tag, 'fixed']},
            tag: 'key',
        },
    )
    consume(dataset=importer_task.output)

    # importer-2: URI from a task in the same DAG
    dsl.importer(artifact_uri=uri_task.output, artifact_class=Dataset)

    # importer-3: URI from the loop item, metadata from outside the loop
    with dsl.ParallelFor(
        [
            {'uri': 'gs://bucket/a.csv'},
            {'uri': 'gs://bucket/b.csv'},
        ]
    ) as item:
        dsl.importer(
            artifact_uri=item.uri,
            artifact_class=Dataset,
            metadata={'tag': tag},
        )


if __name__ == '__main__':
    compiler.Compiler().compile(
        pipeline_func=importer_runtime_inputs,
        package_path=__file__.replace('.py', '.yaml'),
    )
