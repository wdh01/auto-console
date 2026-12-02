from prefect import flow
from prefect.logging import get_run_logger

@flow(name="test-flow1", retries=0, retry_delay_seconds=10)
def flow1():
    logger = get_run_logger()
    logger.info("this is flow 11111")

@flow(name="test-flow2", retries=0)
def flow2():
    logger = get_run_logger()
    logger.info("this is flow 22222")
