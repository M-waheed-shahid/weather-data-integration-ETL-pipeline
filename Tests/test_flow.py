from prefect import flow, task


@task(retries=2, retry_delay_seconds=5)
def say_hello():
    print("Hello from a task")


@flow(log_prints=True)
def test_flow():
    say_hello()


if __name__ == "__main__":
    test_flow()