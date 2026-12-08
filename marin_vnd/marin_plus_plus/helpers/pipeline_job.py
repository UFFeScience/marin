import threading
import time
import uuid
from pyspark.errors import PySparkException


def run_pipeline_job(spark_obj, file_path, bound_max):
    spark_context = spark_obj.spark.sparkContext

    job_group_id = f"pipeline-{uuid.uuid4()}"

    spark_context.setJobGroup(
        job_group_id,
        description="Execução do pipeline marin chamada pelo irace",
        interruptOnCancel=True
    )

    timeout_reached = threading.Event()

    def cancel_job():
        timeout_reached.set()
        print(
            f">>> boundMax de {bound_max:.6f}s atingido. "
            f"Cancelando job Spark...",
            flush=True
        )

        spark_context.cancelJobGroup(job_group_id)

    timer = threading.Timer(bound_max, cancel_job)

    begin = time.monotonic()
    timer.start()

    try:
        spark_obj.logs_word_count(path=file_path)

        elapsed = time.monotonic() - begin

        return {
            "status": "completed",
            "elapsed": elapsed,
            "value": elapsed
        }

    except Exception as error:
        elapsed = time.monotonic() - begin

        if timeout_reached.is_set():
            return {
                "status": "timeout",
                "elapsed": elapsed,

                # Valor devolvido ao irace.
                "value": bound_max
            }

        raise error

    finally:
        timer.cancel()        