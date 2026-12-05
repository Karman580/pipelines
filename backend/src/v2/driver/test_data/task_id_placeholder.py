from kfp import dsl


@dsl.component
def echo(task_name: str, task_id: str):
    print(task_name, task_id)


@dsl.pipeline
def inner(task_id: str):
    echo(task_name=dsl.PIPELINE_TASK_NAME_PLACEHOLDER, task_id=task_id)


@dsl.pipeline
def task_id_placeholder():
    echo(
        task_name=dsl.PIPELINE_TASK_NAME_PLACEHOLDER,
        task_id=dsl.PIPELINE_TASK_ID_PLACEHOLDER)
    echo(
        task_name=dsl.PIPELINE_TASK_NAME_PLACEHOLDER,
        task_id=dsl.PIPELINE_TASK_ID_PLACEHOLDER)
    inner(task_id=dsl.PIPELINE_TASK_ID_PLACEHOLDER)


if __name__ == '__main__':
    from kfp import compiler

    compiler.Compiler().compile(
        pipeline_func=task_id_placeholder,
        package_path=__file__.replace('.py', '.yaml'))
